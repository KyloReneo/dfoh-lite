"""Only synthetic 25-batch jobs; no MRT decoder or network involved."""

import json
import time
from pathlib import Path

import pytest
import yaml
from rich.console import Console
from typer.testing import CliRunner

from dfoh.cli import app
from dfoh.monitoring import RunMonitor, observe
from dfoh.preprocessing.schemas import dataset_writer, schema


@pytest.mark.parametrize("mode", ["normal", "unknown", "known", "cancel", "write_failure", "failure"])
def test_synthetic_25_batches(tmp_path, monkeypatch, config, mode):
    import pyarrow as pa

    clock = [100.0]
    monkeypatch.setattr("dfoh.monitoring.time.monotonic", lambda: clock[0])
    directory = config.paths.processed / "2024-04-15" / "synthetic"
    monitor = RunMonitor(directory, "synthetic")
    monitor.live.console = Console(file=open(tmp_path / "terminal.txt", "w", encoding="utf-8"))
    refreshes = []
    original_update = monitor.live.update

    def refresh(*args, **kwargs):
        refreshes.append(clock[0])
        return original_update(*args, **kwargs)

    monkeypatch.setattr(monitor.live, "update", refresh)
    writes = []
    original_replace = Path.replace

    def replace(path, target):
        if path.name == "run_status.json.tmp":
            writes.append(clock[0])
            if mode == "write_failure":
                raise OSError("synthetic disk failure")
        return original_replace(path, target)

    monkeypatch.setattr(Path, "replace", replace)
    expected = schema("source_file:s value:u64")
    destination = tmp_path / "parts"
    completed = []
    snapshots = []

    def job():
        with monitor:
            observe("stage_transition", stage="synthetic", source_file="synthetic.jsonl",
                    total_elements=25 if mode == "known" else None)
            with dataset_writer(destination, expected, 1) as writer:
                for batch in range(25):
                    clock[0] += 0.25
                    if batch == 12 and mode == "cancel":
                        raise KeyboardInterrupt
                    if batch == 12 and mode == "failure":
                        raise ValueError("synthetic failure")
                    observe(processed_elements=batch + 1, accepted=batch + 1)
                    writer.write_table(pa.Table.from_pylist(
                        [{"source_file": "synthetic.jsonl", "value": batch}], schema=expected))
                    completed.append(batch)
                    snapshots.append(dict(monitor.status))

    started = time.perf_counter()
    if mode == "cancel":
        with pytest.raises(KeyboardInterrupt):
            job()
    elif mode == "failure":
        with pytest.raises(ValueError):
            job()
    else:
        job()
    wall = time.perf_counter() - started
    monitor.live.console.file.close()
    print(f"{mode}: 25-batch wall={wall:.4f}s")
    assert all(right - left >= 1 for left, right in zip(refreshes, refreshes[1:], strict=False))
    assert len(completed) == (12 if mode in {"cancel", "failure"} else 25)
    assert (destination / "_dataset.json").exists() == (mode not in {"cancel", "failure"})
    assert snapshots[-1]["committed_part"] == len(completed)
    assert snapshots[-1]["output_bytes"] > 0
    if mode == "known":
        assert snapshots[0]["percentage"] == 4
        assert snapshots[0]["eta_seconds"] == 6
        assert snapshots[-1]["percentage"] == 100
    else:
        assert snapshots[-1]["percentage"] is None
        assert snapshots[-1]["eta_seconds"] is None
        assert "ETA" not in str(monitor.render().renderable)
    if mode == "write_failure":
        assert not (directory / "run_status.json").exists()
        return
    status = json.loads((directory / "run_status.json").read_text())
    assert status["status"] == {"cancel": "CANCELLED", "failure": "FAILED"}.get(mode, "COMPLETED")
    events = [json.loads(line)["event"] for line in (directory / "events.jsonl").read_text().splitlines()]
    assert events.count("part_commit") == len(completed)
    assert set(events) <= {"stage_transition", "part_commit", "completed", "cancelled", "failed"}
    cfg_path = tmp_path / "config.yaml"
    cfg_path.write_text(yaml.safe_dump(config.model_dump(mode="json")))
    result = CliRunner().invoke(app, ["status", "--run-id", "synthetic", "--config", str(cfg_path)])
    assert result.exit_code == 0, result.output
    assert json.loads(result.output) == status


def test_25_batch_throttling_and_overhead(tmp_path, monkeypatch):
    clock = [100.0]
    monkeypatch.setattr("dfoh.monitoring.time.monotonic", lambda: clock[0])
    monitor = RunMonitor(tmp_path / "run", "throttle")
    writes = []
    replace = Path.replace

    def record(path, target):
        writes.append(clock[0])
        return replace(path, target)

    monkeypatch.setattr(Path, "replace", record)
    monkeypatch.setattr(monitor.live, "start", lambda **kwargs: None)
    monkeypatch.setattr(monitor.live, "stop", lambda: None)
    monkeypatch.setattr(monitor.live, "update", lambda *args, **kwargs: None)
    baseline_start = time.perf_counter()
    for _ in range(25):
        sum(range(10000))
    baseline = time.perf_counter() - baseline_start
    start = time.perf_counter()
    with monitor:
        for batch in range(25):
            sum(range(10000))
            clock[0] += 0.5
            observe(processed_elements=batch + 1)
    monitored = time.perf_counter() - start
    assert writes == [100, 105, 110, 112.5]
    print(f"25 batches: baseline={baseline:.6f}s monitored={monitored:.6f}s delta={monitored - baseline:.6f}s")