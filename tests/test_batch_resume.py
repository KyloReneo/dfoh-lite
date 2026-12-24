"""Durable resume exercised exclusively on a synthetic 25-batch JSONL source."""

import json
from pathlib import Path
from typing import Any, cast

import pyarrow.parquet as pq
import pytest
import yaml
from typer.testing import CliRunner

from dfoh.cli import app
from dfoh.exceptions import PipelineError
from dfoh.ingestion.manifest import read_json, sha256_file
from dfoh.ingestion.mrt_parser import MRTParser
from dfoh.ingestion.pipeline import Pipeline
from dfoh.ingestion.resume import SourceBatches, parse_sources
from dfoh.preprocessing.schemas import dataset_files


def synthetic(config, tmp_path, persist):
    data = config.model_dump(mode="json")
    data["parser"].update(batch_rows=2, persist_mrt_records=persist)
    cfg = type(config).model_validate(data)
    source = tmp_path / "synthetic.jsonl"
    records = []
    for index in range(50):
        records.append(dict(event_time="2024-04-15T00:00:00Z", collector="rrc00",
                            record_type="update", message_type="announcement",
                            peer_asn=1, peer_ip="192.0.2.1", prefix=f"10.0.{index}.0/24",
                            as_path_raw="1 2 3" if index % 3 else "1 {2,3}",
                            next_hop=None, source_file=source.name))
    source.write_text("".join(json.dumps(record) + "\n" for record in records), encoding="utf-8")
    return cfg, source


def interrupt_after_12(monkeypatch):
    from dfoh.ingestion import resume

    original = resume.committed

    def interrupted(path):
        checkpoint = read_json(path.parent / "checkpoint.json")
        assert checkpoint["last_committed_batch"] >= 1
        assert any(part["path"] == str(path.resolve()) for part in checkpoint["parts"])
        original(path)
        if checkpoint["last_committed_batch"] == 12:
            raise KeyboardInterrupt

    monkeypatch.setattr(resume, "committed", interrupted)
    return original


@pytest.mark.parametrize("persist", [True, False])
def test_interrupt_resume_exact_equality(config, tmp_path, monkeypatch, persist):
    cfg, source = synthetic(config, tmp_path, persist)
    pipeline = Pipeline(cfg)
    root = pipeline.interim / cfg.run.run_id / "source_batches"
    original = interrupt_after_12(monkeypatch)
    with pytest.raises(KeyboardInterrupt):
        pipeline.parse_ris([(source, "update")])
    ledger = SourceBatches(root, source, "update", cfg, "jsonl")
    assert ledger.state["status"] == "CANCELLED"
    assert ledger.state["last_committed_batch"] == 12
    assert ledger.state["processed_element_offset"] == 24
    assert all(not path.exists() for name, path in pipeline.outputs.items()
               if name in ledger.schemas)
    ledger_parts = cast(list[dict[str, Any]], ledger.state["parts"])
    committed_before = {part["path"]: (Path(part["path"]).read_bytes(),
                                       Path(part["path"]).stat().st_mtime_ns)
                        for part in ledger_parts}
    monkeypatch.setattr("dfoh.ingestion.resume.committed", original)
    skips = []
    records = MRTParser.records

    def track(self, path, collector, kind, skip=0):
        skips.append(skip)
        yield from records(self, path, collector, kind, skip=skip)

    monkeypatch.setattr(MRTParser, "records", track)
    transformed = []
    from dfoh.ingestion import resume

    writer = resume.write_rows
    normalize = resume.preprocess_routes

    def track_write(path, *args, **kwargs):
        if path.parent == ledger.directory:
            transformed.append(int(path.name.split("-")[1]))
        return writer(path, *args, **kwargs)

    def track_normalize(batch, clean, rejected, config):
        transformed.append(int(clean.name.split("-")[1]))
        return normalize(batch, clean, rejected, config)

    monkeypatch.setattr(resume, "write_rows", track_write)
    monkeypatch.setattr(resume, "preprocess_routes", track_normalize)
    config_path = tmp_path / "config.yaml"
    config_path.write_text(yaml.safe_dump(cfg.model_dump(mode="json")))
    result = CliRunner().invoke(app, ["resume", "--run-id", cfg.run.run_id,
                                     "--config", str(config_path)])
    assert result.exit_code == 0, result.output
    assert skips == [24]
    assert transformed == list(range(13, 26))
    assert all((Path(path).read_bytes(), Path(path).stat().st_mtime_ns) == value
               for path, value in committed_before.items())
    final = read_json(ledger.path)
    assert final["status"] == "COMPLETE"
    assert final["last_committed_batch"] == 25
    assert final["processed_element_offset"] == 50
    baseline = {name: tmp_path / "baseline" / path.name for name, path in pipeline.outputs.items()}
    parse_sources([(source, "update")], cfg, MRTParser(cfg.parser), tmp_path / "baseline-ledgers", baseline)
    for name in ledger.schemas:
        assert pq.read_table(pipeline.outputs[name]).equals(pq.read_table(baseline[name]))
        assert sha256_file(pipeline.outputs[name]) == sha256_file(baseline[name])
        assert [part.read_bytes() for part in dataset_files(pipeline.outputs[name])] == [
            part.read_bytes() for part in dataset_files(baseline[name])]


@pytest.mark.parametrize("change", ["corrupt", "source", "config", "schema", "batch_size"])
def test_safe_rejection(config, tmp_path, monkeypatch, change):
    cfg, source = synthetic(config, tmp_path, False)
    pipeline = Pipeline(cfg)
    original = interrupt_after_12(monkeypatch)
    with pytest.raises(KeyboardInterrupt):
        pipeline.parse_ris([(source, "update")])
    monkeypatch.setattr("dfoh.ingestion.resume.committed", original)
    root = pipeline.interim / cfg.run.run_id / "source_batches"
    ledger = SourceBatches(root, source, "update", cfg, "jsonl")
    before = ledger.path.read_bytes()
    ledger_parts = cast(list[dict[str, Any]], ledger.state["parts"])
    part = Path(ledger_parts[0]["path"])
    if change == "corrupt":
        part.write_bytes(b"corrupt")
    elif change == "source":
        source.write_text(source.read_text() + "\n")
    elif change == "schema":
        from dfoh.preprocessing.schemas import ROUTES
        monkeypatch.setattr("dfoh.ingestion.resume.ROUTES", ROUTES.with_metadata({b"schema_version": b"changed"}))
    else:
        data = cfg.model_dump(mode="json")
        if change == "config":
            data["filters"]["drop_loops"] = False
        else:
            data["parser"]["batch_rows"] = 3
        cfg = type(cfg).model_validate(data)
    with pytest.raises(PipelineError, match="Invalid committed part|Resume fingerprint changed"):
        Pipeline(cfg).parse_ris([(source, "update")])
    assert ledger.path.read_bytes() == before
    assert not pipeline.outputs["routes_clean"].exists()


def test_failure_and_crash_orphan(config, tmp_path, monkeypatch):
    cfg, source = synthetic(config, tmp_path, True)
    pipeline = Pipeline(cfg)
    from dfoh.ingestion import resume
    original = resume.write_json

    def failed_checkpoint(path, value):
        if path.name == "checkpoint.json" and value["last_committed_batch"] == 13:
            raise OSError("synthetic checkpoint failure after part rename")
        original(path, value)

    monkeypatch.setattr(resume, "write_json", failed_checkpoint)
    with pytest.raises(OSError):
        pipeline.parse_ris([(source, "update")])
    root = pipeline.interim / cfg.run.run_id / "source_batches"
    ledger = SourceBatches(root, source, "update", cfg, "jsonl")
    assert ledger.state["status"] == "FAILED"
    assert ledger.state["last_committed_batch"] == 12
    assert not pipeline.outputs["mrt_records"].exists()
    monkeypatch.setattr(resume, "write_json", original)
    Pipeline(cfg).parse_ris([(source, "update")])
    assert pq.read_table(pipeline.outputs["mrt_records"]).num_rows == 50


@pytest.mark.parametrize("change", ["offset", "batch", "duplicate_part", "part_output", "status"])
def test_invalid_checkpoint_structure_rejected(config, tmp_path, monkeypatch, change):
    from dfoh.ingestion.manifest import write_json
    cfg, source = synthetic(config, tmp_path, True)
    pipeline = Pipeline(cfg)
    interrupt_after_12(monkeypatch)
    with pytest.raises(KeyboardInterrupt):
        pipeline.parse_ris([(source, "update")])
    root = pipeline.interim / cfg.run.run_id / "source_batches"
    ledger = SourceBatches(root, source, "update", cfg, "jsonl")
    state = read_json(ledger.path)
    if change == "offset":
        state["processed_element_offset"] = 0
    elif change == "batch":
        state["last_committed_batch"] = 13
    elif change == "duplicate_part":
        state["parts"][1] = state["parts"][0]
    elif change == "part_output":
        state["parts"][0]["output"] = "unknown"
    else:
        state["status"] = "INVALID"
    write_json(ledger.path, state)
    with pytest.raises(PipelineError, match="checkpoint"):
        SourceBatches(root, source, "update", cfg, "jsonl")