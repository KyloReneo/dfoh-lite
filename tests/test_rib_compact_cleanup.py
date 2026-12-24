"""Success-only compact cleanup: synthetic inputs, never cached/full RIB data."""

import json

import pytest
import yaml
from typer.testing import CliRunner

from dfoh.cli import app
from dfoh.ingestion import rib_compact as compact
from dfoh.ingestion.manifest import read_json, sha256_file
from dfoh.monitoring import RunMonitor


def setup_job(config, tmp_path):
    source = tmp_path / "raw" / "bview.jsonl"
    source.parent.mkdir()
    row = dict(event_time="2024-04-15T00:00:00Z", message_type="announcement",
               prefix="192.0.2.0/24", as_path_raw="1 2 3", peer_asn=1,
               peer_ip="192.0.2.1", next_hop=None)
    source.write_text((json.dumps(row) + "\n") * 20000)
    raw_manifest = source.parent / "manifest.json"
    raw_manifest.write_text(json.dumps({"sha256": sha256_file(source)}))
    root = config.paths.interim / str(config.run.detection_date) / config.run.run_id / "rib_compact"
    run = config.paths.processed / str(config.run.detection_date) / config.run.run_id
    return source, raw_manifest, root, run


def size(root):
    return sum(path.stat().st_size for path in root.rglob("*") if path.is_file())


def test_success_cleanup_order_and_idempotent_resume(config, tmp_path, monkeypatch):
    source, raw_manifest, root, run = setup_job(config, tmp_path)
    preserved_raw = source.read_bytes(), raw_manifest.read_bytes()
    cleanup = compact.cleanup_success
    measurements = {}

    def verify_order(root, destination, summary):
        assert summary["status"] == "COMPLETE"
        assert read_json(root / "completed.json")["status"] == "COMPLETE"
        assert read_json(destination / "dataset_manifest.json")["outputs"] == summary["report"]["outputs"]
        assert read_json(destination / "quality_report.json")["status"] == "COMPLETE"
        assert read_json(run / "run_status.json")["status"] == "COMPLETE"
        compact.validate_final(destination, summary["report"])
        assert list(root.rglob("*.parquet"))
        # Confirm obsolete files are removed without reaching outside owned staging.
        staging = root / summary["staging_directory"]
        (staging / "obsolete").mkdir()
        (staging / "obsolete" / "orphan.tmp").write_bytes(b"temporary")
        (destination / "spill" / "orphan.tmp").write_bytes(b"spill")
        measurements["before"] = size(root) + size(run)
        cleanup(root, destination, summary)
        measurements["after"] = size(root) + size(run)

    monkeypatch.setattr(compact, "cleanup_success", verify_order)
    with RunMonitor(run, config.run.run_id):
        report = compact.rib_compact(source, config, 20000)
    assert not list(root.rglob("*.parquet"))
    assert sorted(path.name for path in root.iterdir()) == ["completed.json", "request.json"]
    output = run / "rib_compact"
    assert not (output / "spill").exists()
    assert not (output / "merge_profile.json").exists()
    for filename in ("edges.parquet", "paths.parquet", "rejections.parquet", "_compact.json",
                     "dataset_manifest.json", "quality_report.json"):
        assert (output / filename).exists()
    assert (source.read_bytes(), raw_manifest.read_bytes()) == preserved_raw
    assert (run / "events.jsonl").exists() and (run / "run_status.json").exists()
    assert measurements["after"] < measurements["before"]
    print(f"synthetic compact retained bytes: {measurements}")
    monkeypatch.setattr(compact, "cleanup_success", cleanup)
    monkeypatch.setattr(compact, "MRTParser", lambda *_: pytest.fail("Must not reparse completed run"))
    assert compact.rib_compact(source, config, 20000) == report
    config_path = tmp_path / "config.yaml"
    config_path.write_text(yaml.safe_dump(config.model_dump(mode="json")))
    result = CliRunner().invoke(app, ["resume", "--run-id", config.run.run_id,
                                     "--config", str(config_path)])
    assert result.exit_code == 0, result.output
    (output / "edges.parquet").write_bytes(b"corrupt")
    with pytest.raises(Exception, match="Invalid final compact output"):
        compact.rib_compact(source, config, 20000)


@pytest.mark.parametrize("failure", ["cancel", "failed", "low_disk", "validation", "manifest"])
def test_unsuccessful_runs_retain_parts(config, tmp_path, monkeypatch, failure):
    source, _, root, run = setup_job(config, tmp_path)
    from dfoh.ingestion import resume
    committed = resume.committed
    validate = compact.validate_final
    reserve = compact.reserve_disk
    write = compact.write_json

    def fail(path):
        committed(path)
        if failure == "cancel":
            raise KeyboardInterrupt
        raise RuntimeError("synthetic processing failure")

    def invalid(*args):
        raise ValueError("synthetic failed final validation")

    def low_disk(path, spill=False):
        if spill:
            raise OSError("synthetic low-disk abort")
        reserve(path, spill)

    def fail_manifest(path, value):
        if path.name == "dataset_manifest.json":
            raise OSError("synthetic manifest write failure")
        write(path, value)

    if failure in {"cancel", "failed"}:
        monkeypatch.setattr(resume, "committed", fail)
    elif failure == "validation":
        monkeypatch.setattr(compact, "validate_final", invalid)
    elif failure == "manifest":
        monkeypatch.setattr(compact, "write_json", fail_manifest)
    else:
        monkeypatch.setattr(compact, "reserve_disk", low_disk)
    error = {"cancel": KeyboardInterrupt, "failed": RuntimeError,
             "validation": ValueError, "low_disk": OSError, "manifest": OSError}[failure]
    with pytest.raises(error), RunMonitor(run, config.run.run_id):
        compact.rib_compact(source, config, 20000)
    parts = {path: path.read_bytes() for path in root.rglob("*.parquet")}
    assert parts
    assert not (root / "completed.json").exists()
    assert not (run / "rib_compact" / "dataset_manifest.json").exists()
    assert not (run / "rib_compact" / "quality_report.json").exists()
    assert not (run / "rib_compact" / "_compact.json").exists()
    assert read_json(run / "run_status.json")["status"] in {"FAILED", "CANCELLED"}
    monkeypatch.setattr(resume, "committed", committed)
    monkeypatch.setattr(compact, "validate_final", validate)
    monkeypatch.setattr(compact, "reserve_disk", reserve)
    monkeypatch.setattr(compact, "write_json", write)
    # Keep the identical fingerprint; suppress cleanup only at its boundary.
    monkeypatch.setattr(compact, "cleanup_success", lambda *args: None)
    with RunMonitor(run, config.run.run_id):
        compact.rib_compact(source, config, 20000)
    assert all(path.read_bytes() == content for path, content in parts.items())


def test_cleanup_failure_warns_and_keeps_valid_outputs(config, tmp_path, monkeypatch, caplog):
    source, _, root, run = setup_job(config, tmp_path)

    def denied(*args, **kwargs):
        raise PermissionError("synthetic cleanup denied")

    monkeypatch.setattr(compact.shutil, "rmtree", denied)
    with RunMonitor(run, config.run.run_id):
        report = compact.rib_compact(source, config, 20000)
    assert report["status"] == "COMPLETE"
    compact.validate_final(run / "rib_compact", report)
    assert list(root.rglob("*.parquet"))
    assert read_json(root / "completed.json")["status"] == "COMPLETE"
    assert read_json(run / "run_status.json")["status"] == "COMPLETE"
    assert "cleanup denied" in caplog.text
    events = [json.loads(line) for line in (run / "events.jsonl").read_text().splitlines()]
    assert any(event["event"] == "warning" and "cleanup denied" in event["warning"] for event in events)
    assert read_json(run / "rib_compact" / "quality_report.json")["warnings"]


@pytest.mark.parametrize("artifact", ["dataset_manifest.json", "quality_report.json", "_compact.json"])
def test_completed_resume_requires_publication_artifacts(config, tmp_path, monkeypatch, artifact):
    source, _, root, run = setup_job(config, tmp_path)
    config.rib_compact.cleanup_parts_after_success = False
    compact.rib_compact(source, config, 10000)
    (run / "rib_compact" / artifact).unlink()
    monkeypatch.setattr(compact, "cleanup_success", lambda *args: pytest.fail("Unsafe cleanup"))
    with pytest.raises(Exception, match="Incomplete or inconsistent"):
        compact.rib_compact(source, config, 10000)
    assert list(root.rglob("*.parquet"))


def test_telemetry_probe_failure_does_not_fail_compact(config, tmp_path, monkeypatch):
    source, _, root, run = setup_job(config, tmp_path)

    def denied():
        raise OSError("synthetic unavailable process metrics")

    monkeypatch.setattr(compact.psutil, "Process", denied)
    report = compact.rib_compact(source, config, 10000)
    assert report["status"] == "COMPLETE"
    assert not list(root.rglob("*.parquet"))