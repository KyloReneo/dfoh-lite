import logging
import os
import threading
from types import SimpleNamespace

import pytest

from dfoh.monitoring import RunMonitor, configure_logging, heartbeat


def test_monitor_status_starts_with_pid_and_unknown_metrics_are_null(tmp_path):
    monitor = RunMonitor(tmp_path / "run", "synthetic")

    assert monitor.status["process_id"] == os.getpid()
    assert monitor.status["process_rss_bytes"] is None
    assert monitor.status["process_peak_rss_bytes"] is None
    assert monitor.status["process_cpu_percent"] is None
    assert monitor.status["total_ram_bytes"] is None
    assert monitor.status["total_disk_bytes"] is None
    assert monitor.status["ipv4_elements"] is None
    assert monitor.status["ipv6_filtered"] is None
    assert monitor.status["rejection_counts"] is None
    assert monitor.status["duckdb_spill_bytes"] is None
    assert monitor.status["compact_edge_count"] is None
    assert monitor.status["compact_path_count"] is None

    monitor.update(processed_elements=None, total_elements=None)

    assert monitor.status["processed_elements"] is None
    assert monitor.status["elements_per_second"] is None
    assert monitor.status["percentage"] is None
    assert monitor.status["eta_seconds"] is None


def test_monitor_samples_cpu_after_initial_prior_sample(tmp_path, monkeypatch):
    class Process:
        def __init__(self, process_id):
            self.process_id = process_id
            self.cpu_samples = iter([0.0, 17.5])

        def cpu_percent(self, interval=None):
            return next(self.cpu_samples)

        def memory_info(self):
            return SimpleNamespace(rss=1024, peak_wset=2048)

    monkeypatch.setattr("dfoh.monitoring.psutil.Process", Process)
    monkeypatch.setattr(
        "dfoh.monitoring.psutil.virtual_memory",
        lambda: SimpleNamespace(available=4096, total=8192),
    )
    monkeypatch.setattr(
        "dfoh.monitoring.shutil.disk_usage",
        lambda path: SimpleNamespace(free=16384, total=32768),
    )
    monitor = RunMonitor(
        tmp_path / "run",
        "synthetic",
        configured_disk_reserve_bytes=2048,
    )

    monitor.update(
        ipv4_records=12,
        filtered_ipv6_records=3,
        rejection_counts_by_reason={"invalid_path": 2},
    )

    assert monitor.status["process_id"] == os.getpid()
    assert monitor.status["process_rss_bytes"] == 1024
    assert monitor.status["process_peak_rss_bytes"] == 2048
    assert monitor.status["process_cpu_percent"] == 17.5
    assert monitor.status["available_ram_bytes"] == 4096
    assert monitor.status["total_ram_bytes"] == 8192
    assert monitor.status["free_disk_bytes"] == 16384
    assert monitor.status["total_disk_bytes"] == 32768
    assert monitor.status["configured_disk_reserve_bytes"] == 2048
    assert monitor.status["ipv4_elements"] == 12
    assert monitor.status["ipv6_filtered"] == 3
    assert monitor.status["rejection_counts"] == {"invalid_path": 2}


def test_heartbeat_reports_liveness_and_failure(tmp_path, caplog, monkeypatch):
    reported = threading.Event()

    monitor = RunMonitor(tmp_path / "run", "synthetic")
    original = monitor.update

    def update(*args, **kwargs):
        reported.set()
        original(*args, **kwargs)

    monkeypatch.setattr(monitor, "update", update)
    output = tmp_path / "output.parquet"
    output.with_name(output.name + ".tmp").write_bytes(b"data")
    with caplog.at_level(logging.INFO), pytest.raises(ValueError, match="test failure"):
        with monitor:
            reported.clear()
            with heartbeat("routes", [output], interval=0.01):
                assert reported.wait(2)
                raise ValueError("test failure")
    assert "event=heartbeat" not in caplog.text
    assert monitor.status["status"] == "FAILED"
    assert not any(t.name == "pipeline-heartbeat" for t in threading.enumerate())


def test_persistent_log_has_context_and_traceback(tmp_path):
    root = logging.getLogger()
    original_handlers, original_level = root.handlers[:], root.level
    root.handlers = []
    try:
        path = configure_logging(tmp_path, "INFO", "smoke-run", "run")
        try:
            raise RuntimeError("synthetic error")
        except RuntimeError:
            logging.getLogger(__name__).exception("event=test_error")
        for handler in root.handlers:
            handler.flush()
        text = path.read_text(encoding="utf-8")
        assert "run=smoke-run" in text
        assert "pid=" in text
        assert "command='run'" in text
        assert "Traceback" in text
        assert "synthetic error" in text
    finally:
        for handler in root.handlers:
            handler.close()
        root.handlers = original_handlers
        root.setLevel(original_level)
