"""Persistent CLI logs and lightweight progress heartbeats for batch jobs."""

import json
import logging
import os
import shutil
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from contextvars import ContextVar
from datetime import UTC, datetime
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any

import psutil
from rich.live import Live
from rich.panel import Panel
from rich.text import Text

LOG = logging.getLogger(__name__)
ACTIVE: ContextVar["RunMonitor | None"] = ContextVar("run_monitor", default=None)
DEFER_COMMITS: ContextVar[bool] = ContextVar("defer_commits", default=False)


def observe(event: str | None = None, **values: Any) -> None:
    """Best-effort batch/commit hook; never part of data correctness."""
    with suppress(Exception):
        monitor = ACTIVE.get()
        if monitor is not None:
            monitor.update(event, **values)


def committed(path: Path, *, batch: int | None = None, offset: int | None = None) -> None:
    """Called only after an existing writer's successful publication boundary."""
    with suppress(Exception):
        if DEFER_COMMITS.get():
            return
        monitor = ACTIVE.get()
        if monitor is not None:
            committed_bytes = path.stat().st_size
            monitor.update(
                "part_commit",
                output_bytes=(monitor.status.get("output_bytes") or 0) + committed_bytes,
                staging_bytes=(monitor.status.get("staging_bytes") or 0) + committed_bytes,
                **({"committed_batch": batch, "committed_part": batch,
                    "committed_offset": offset, "resumable_batch": batch + 1}
                   if batch is not None else {}),
            )


class RunMonitor:
    """One bounded display and atomic snapshot, independent of checkpoints.

    All counters are stage-local. Output bytes count files committed during this
    invocation (including replayed parts), not an expensive recursive disk scan.
    """

    def __init__(
        self,
        directory: Path,
        run_id: str,
        *,
        configured_disk_reserve_bytes: int | None = None,
    ):
        self.directory = directory
        self.process: psutil.Process | None = None
        with suppress(Exception):
            self.process = psutil.Process(os.getpid())
            self.process.cpu_percent(interval=None)
        self.status: dict[str, Any] = {
            "run_id": run_id,
            "process_id": os.getpid(),
            "status": "RUNNING",
            "stage": "starting",
            "source_file": None,
            "processed_elements": 0,
            "total_elements": None,
            "estimated_total_elements": None,
            "accepted": 0,
            "rejected": 0,
            "rejection_counts": None,
            "ipv4_elements": None,
            "ipv6_filtered": None,
            "committed_part": 0,
            "committed_batch": None,
            "committed_offset": 0,
            "resumable_batch": None,
            "phase": "processing",
            "output_bytes": 0,
            "staging_bytes": 0,
            "configured_disk_reserve_bytes": configured_disk_reserve_bytes,
            "process_rss_bytes": None,
            "process_peak_rss_bytes": None,
            "process_cpu_percent": None,
            "available_ram_bytes": None,
            "total_ram_bytes": None,
            "free_disk_bytes": None,
            "total_disk_bytes": None,
            "duckdb_spill_bytes": None,
            "compact_edge_count": None,
            "compact_path_count": None,
        }
        self.started = time.monotonic()
        self.rate_offset = 0
        self.last_display = self.last_write = float("-inf")
        self.lock = threading.RLock()
        self.live = Live(auto_refresh=False, transient=False)

    def __enter__(self) -> "RunMonitor":
        self.token = ACTIVE.set(self)
        self.handler = _WarningEvents(self)
        logging.getLogger().addHandler(self.handler)
        with suppress(Exception):
            self.live.start(refresh=False)
        self.update("stage_transition")
        return self

    def __exit__(self, kind: Any, error: Any, traceback: Any) -> None:
        state = "CANCELLED" if kind and issubclass(kind, KeyboardInterrupt) else (
            "FAILED" if kind else ("COMPLETE" if self.status["status"] == "COMPLETE" else "COMPLETED")
        )
        self.update("completed" if state == "COMPLETE" else state.lower(),
                    status=state, error=str(error) if error else None)
        with suppress(Exception):
            self.live.stop()
        logging.getLogger().removeHandler(self.handler)
        ACTIVE.reset(self.token)

    def update(self, event: str | None = None, **values: Any) -> None:
        with self.lock, suppress(Exception):
            now = time.monotonic()
            if event == "stage_transition":
                self.started = now
                self.rate_offset = 0
                self.status.update(processed_elements=0, total_elements=None,
                                   accepted=0, rejected=0, source_file=None)
            self.status.update(values)
            if values.get("phase") == "replay":
                self.rate_offset = values.get("committed_offset", 0)
            elif values.get("phase") == "processing" and self.status.get("replay_target") is not None:
                self.started = now
                self.rate_offset = self.status.get("committed_offset", 0)
                self.status["replay_target"] = None
            if "rejection_counts_by_reason" in values:
                self.status["rejection_counts"] = values["rejection_counts_by_reason"]
            if "filtered_ipv6_records" in values:
                self.status["ipv6_filtered"] = values["filtered_ipv6_records"]
            if "ipv4_records" in values:
                self.status["ipv4_elements"] = values["ipv4_records"]
            if event == "part_commit" and self.status.get("committed_batch") is None:
                self.status["committed_part"] += 1
            elapsed = max(now - self.started, 0)
            processed = self.status["processed_elements"]
            total = self.status["total_elements"]
            rate = ((processed - self.rate_offset) / elapsed
                    if processed is not None and elapsed and self.status.get("phase") != "replay"
                    else None)
            percentage = (
                100 * processed / total
                if processed is not None and total is not None and total > 0 else None
            )
            eta = (
                max(total - processed, 0) / rate
                if total is not None and processed is not None and rate else None
            )
            self.status.update(
                updated_at=datetime.now(UTC).isoformat(), elapsed_stage_seconds=elapsed,
                elements_per_second=rate,
                percentage=percentage,
                eta_seconds=eta,
            )
            due = now - self.last_write >= 5
            final = event in {"completed", "cancelled", "failed"}
            if now - self.last_display >= 1 or due or event == "part_commit" or final:
                self._sample_resources()
            if event:
                with suppress(Exception):
                    self.directory.mkdir(parents=True, exist_ok=True)
                    with (self.directory / "events.jsonl").open("a", encoding="utf-8") as handle:
                        handle.write(json.dumps({"event": event, **self.status}) + "\n")
            if due or event == "part_commit" or final:
                self.last_write = now
                with suppress(Exception):
                    self.directory.mkdir(parents=True, exist_ok=True)
                    temporary = self.directory / "run_status.json.tmp"
                    temporary.write_text(json.dumps(self.status, indent=2), encoding="utf-8")
                    temporary.replace(self.directory / "run_status.json")
            if now - self.last_display >= 1:
                self.last_display = now
                with suppress(Exception):
                    self.live.update(self.render(), refresh=True)

    def render(self) -> Panel:
        s = self.status
        processed = s.get("processed_elements")
        total = s.get("total_elements")
        progress = str(processed) if processed is not None else "collecting..."
        if total is not None:
            percentage = s.get("percentage")
            eta = s.get("eta_seconds")
            percent_text = f"{percentage:.1f}%" if percentage is not None else "-"
            eta_text = f"{eta:.1f}s" if eta is not None else "-"
            progress += f" / {total}  {percent_text}  ETA {eta_text}"
        rate = s.get("elements_per_second")
        rate_text = f"{rate:.1f}/s" if rate is not None else "-"
        elapsed = s.get("elapsed_stage_seconds")
        elapsed_text = f"{elapsed:.1f}s" if elapsed is not None else "-"
        def display(key: str) -> str:
            value = s.get(key)
            return str(value) if value is not None else "-"

        text = (
            f"{s['run_id']} | {s['status']} | {s['stage']} | PID {s['process_id']}\n"
            f"Source: {s['source_file'] or '-'}\n"
            + (f"Replaying to committed offset {s['replay_target']:,}\n"
               if s.get("phase") == "replay" and s.get("replay_target") is not None else "")
            + f"Committed batch: {display('committed_batch')} | Offset: {display('committed_offset')} | "
            f"Resumable batch: {display('resumable_batch')}\n"
            f"Elements: {progress} | {rate_text}\n"
            f"Accepted: {display('accepted')} | Rejected: {display('rejected')} | "
            f"IPv4: {display('ipv4_elements')} | IPv6 filtered: {display('ipv6_filtered')}\n"
            f"Rejection counts: {s.get('rejection_counts') if s.get('rejection_counts') is not None else '-'}\n"
            f"RSS: {display('process_rss_bytes')} B | Peak RSS: {display('process_peak_rss_bytes')} B | "
            f"CPU: {display('process_cpu_percent')}%\n"
            f"RAM: {display('available_ram_bytes')} / {display('total_ram_bytes')} B | "
            f"Disk: {display('free_disk_bytes')} / {display('total_disk_bytes')} B\n"
            f"Output: {display('output_bytes')} B | Staging: {display('staging_bytes')} B | "
            f"Elapsed: {elapsed_text}"
        )
        return Panel(Text(text), title="dfoh")

    def _sample_resources(self) -> None:
        probes: list[tuple[str, Any]] = [
            ("available_ram_bytes", lambda: psutil.virtual_memory().available),
            ("total_ram_bytes", lambda: psutil.virtual_memory().total),
        ]
        process = self.process
        if process is not None:
            def process_memory() -> Any:
                memory = process.memory_info()
                peak = getattr(memory, "peak_wset", getattr(memory, "peak_rss", None))
                return memory.rss, peak

            probes.extend([
                ("_process_memory", process_memory),
                ("process_cpu_percent", lambda: process.cpu_percent(interval=None)),
            ])

        disk_path = self.directory
        while not disk_path.exists() and disk_path != disk_path.parent:
            disk_path = disk_path.parent
        probes.extend([
            ("free_disk_bytes", lambda: shutil.disk_usage(disk_path).free),
            ("total_disk_bytes", lambda: shutil.disk_usage(disk_path).total),
        ])
        for key, probe in probes:
            try:
                value = probe()
                if key == "_process_memory":
                    self.status["process_rss_bytes"], peak = value
                    if peak is not None:
                        self.status["process_peak_rss_bytes"] = peak
                else:
                    self.status[key] = value
            except Exception:
                continue


class _WarningEvents(logging.Handler):
    def __init__(self, monitor: RunMonitor):
        super().__init__(logging.WARNING)
        self.monitor = monitor

    def emit(self, record: logging.LogRecord) -> None:
        with suppress(Exception):
            self.monitor.update("warning", warning=record.getMessage())


def configure_logging(directory: Path, level: str, run_id: str, command: str) -> Path:
    """Append bounded rotating logs alongside outputs, also retaining console logs."""
    directory.mkdir(parents=True, exist_ok=True)
    destination = directory / "pipeline.log"
    handler = RotatingFileHandler(
        destination, maxBytes=10 * 1024 * 1024, backupCount=5, encoding="utf-8"
    )
    formatter = logging.Formatter(
        f"%(asctime)sZ %(levelname)s pid=%(process)d run={run_id} "
        f"command={command!r} %(name)s %(message)s"
    )
    formatter.converter = time.gmtime
    handler.setFormatter(formatter)
    logging.basicConfig(level=level, handlers=[logging.StreamHandler(), handler], force=True)
    logging.getLogger().handlers[0].setFormatter(formatter)
    LOG.info("event=logging_ready log_file=%s", destination.resolve())
    return destination


@contextmanager
def heartbeat(label: str, outputs: list[Path], interval: float = 1) -> Iterator[None]:
    """Reuse the existing heartbeat thread for display/status, never progress logs."""
    stopped = threading.Event()
    monitor = ACTIVE.get()

    def report() -> None:
        while not stopped.wait(interval):
            with suppress(Exception):
                if monitor is not None:
                    monitor.update()

    thread = threading.Thread(target=report, name="pipeline-heartbeat", daemon=True)
    thread.start()
    try:
        yield
    finally:
        stopped.set()
        thread.join()
