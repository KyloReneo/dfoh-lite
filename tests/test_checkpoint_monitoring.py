"""Focused synthetic checkpoint replay/counter and permanent sharing-error checks."""

import json
from pathlib import Path

import pytest

from dfoh.ingestion import manifest
from dfoh.ingestion.mrt_parser import MRTParser
from dfoh.ingestion.resume import SourceBatches
from dfoh.monitoring import ACTIVE, RunMonitor


def test_resumed_global_batch_and_replay(config, tmp_path, monkeypatch):
    source = tmp_path / "source.jsonl"
    row = dict(event_time="2024-04-15T00:00:00Z", message_type="announcement",
               prefix="192.0.2.0/24", as_path_raw="1 2 3")
    source.write_text((json.dumps(row) + "\n") * 50)
    parser = MRTParser(config.parser)
    ledger = SourceBatches(tmp_path / "ledger", source, "rib", config, "jsonl", max_elements=24)
    ledger.run(parser)
    ledger.state["status"] = "CANCELLED"
    manifest.write_json(ledger.path, ledger.state)
    ledger = SourceBatches(tmp_path / "ledger", source, "rib", config, "jsonl")
    records = parser.records
    replay_seen = []
    monitor = RunMonitor(tmp_path / "monitor", "synthetic")

    def replay(*args, **kwargs):
        assert kwargs["skip"] == 24
        replay_seen.append(dict(monitor.status))
        assert "Replaying to committed offset 24" in str(monitor.render().renderable)
        yield from records(*args, **kwargs)

    monkeypatch.setattr(parser, "records", replay)
    token = ACTIVE.set(monitor)
    try:
        ledger.run(parser)
    finally:
        ACTIVE.reset(token)
    assert replay_seen[0]["phase"] == "replay"
    assert replay_seen[0]["elements_per_second"] is None
    assert replay_seen[0]["committed_batch"] == 12
    assert replay_seen[0]["committed_offset"] == 24
    assert monitor.status["committed_batch"] == monitor.status["committed_part"] == 25
    assert monitor.status["committed_offset"] == monitor.status["processed_elements"] == 50
    assert monitor.status["resumable_batch"] == 26
    assert monitor.rate_offset == 24
    monitor.update("stage_transition", stage="replay", phase="replay", replay_target=15040000,
                   committed_offset=15040000, processed_elements=15040000)
    assert "Replaying to committed offset 15,040,000" in str(monitor.render().renderable)
    assert monitor.status["elements_per_second"] is None


def test_persistent_checkpoint_error_retains_parts_and_records_path(config, tmp_path, monkeypatch):
    source = tmp_path / "source.jsonl"
    row = dict(event_time="2024-04-15T00:00:00Z", message_type="announcement",
               prefix="192.0.2.0/24", as_path_raw="1 2 3")
    source.write_text((json.dumps(row) + "\n") * 6)
    parser = MRTParser(config.parser)
    ledger = SourceBatches(tmp_path / "ledger", source, "rib", config, "jsonl", max_elements=2)
    ledger.run(parser)
    ledger.state["status"] = "CANCELLED"
    manifest.write_json(ledger.path, ledger.state)
    previous = ledger.path.read_bytes()
    parts = {path: path.read_bytes() for path in ledger.directory.glob("*.parquet")}
    ledger = SourceBatches(tmp_path / "ledger", source, "rib", config, "jsonl")
    replace = Path.replace

    def fail(source, target):
        if Path(target) == ledger.path:
            error = PermissionError(13, "Access is denied", str(target))
            error.winerror = 32
            raise error
        return replace(source, target)

    monkeypatch.setattr(Path, "replace", fail)
    monkeypatch.setattr(manifest.time, "sleep", lambda _: None)
    with pytest.raises(PermissionError):
        ledger.run(parser)
    assert ledger.path.read_bytes() == previous
    assert all(path.read_bytes() == data for path, data in parts.items())
    failure = manifest.read_json(ledger.directory / "checkpoint_failure.json")
    assert failure["status"] == "FAILED"
    assert failure["attempted_path"] == str(ledger.path.resolve())
    assert failure["windows_error_code"] == 32