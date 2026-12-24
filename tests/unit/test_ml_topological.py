"""Synthetic published features and candidate/evidence handoff only."""

import csv
from datetime import timedelta

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from typer.testing import CliRunner

from dfoh.cli import app
from dfoh.exceptions import PipelineError
from dfoh.exports import ml_topological as ml
from dfoh.features.dataset import extract_topological_features
from dfoh.features.topological import FEATURE_NAMES
from dfoh.ingestion.manifest import read_json, sha256_file, write_json
from dfoh.preprocessing.schemas import CANDIDATE_PATHS, CANDIDATES, write_rows
from tests.integration.test_feature_extraction import inputs


@pytest.fixture
def published(config, tmp_path):
    topology, candidates = inputs(config, tmp_path, pairs=((1, 3),))
    row = pq.read_table(candidates).to_pylist()[0]
    row.update(observation_count=2, unique_path_count=1, unique_observation_count=2,
               last_seen=row["first_seen"] + timedelta(minutes=5), origin_adjacent_count=2)
    write_rows(candidates, [row], CANDIDATES)
    evidence = tmp_path / "evidence.parquet"
    records = [dict(detection_date=config.run.detection_date, asn_low=1, asn_high=3,
        path_id=str(n), observation_id=str(n), path_sequence_id="path", event_time=stamp,
        collector="rrc00", peer_asn=1, prefix="192.0.2.0/24", origin_asn=3,
        as_path=[1, 3], candidate_hop=0, candidate_at_origin=True,
        source_file=f"updates.20240415.00{n * 5:02}.gz", pipeline_run_id=config.run.run_id)
        for n, stamp in enumerate((row["first_seen"], row["last_seen"]))]
    write_rows(evidence, records, CANDIDATE_PATHS)
    extract_topological_features(topology, candidates, tmp_path / "features", config)
    features = tmp_path / "features/topological_features.csv"
    return candidates, evidence, features, topology, tmp_path / "ml", config


def test_exact_columns_values_metadata_and_retry(published):
    candidates, evidence, features, topology, out, config = published
    before = {p: p.read_bytes() for p in (candidates, evidence, features, topology)}
    result = ml.export_ml_topological(*published)
    with (out / ml.FILENAME).open(newline="") as f:
        reader = csv.DictReader(f)
        assert reader.fieldnames == list(ml.COLUMNS) and len(reader.fieldnames) == 29
        rows = list(reader)
    canonical = next(csv.DictReader(features.open()))
    assert len(rows) == result["row_count"] == 1
    assert rows[0]["candidate_id"] == canonical["candidate_id"]
    assert all(rows[0][n] == canonical[n] for n in FEATURE_NAMES)
    assert rows[0]["distinct_interval_count"] == "2"
    assert rows[0]["recurrence_status"] == "repeated_within_window"
    assert rows[0]["observation_count"] == "2"
    assert sha256_file(out / ml.FILENAME) == result["sha256"]
    assert ml.export_ml_topological(*published) == result
    assert all(p.read_bytes() == v for p, v in before.items())
    assert not list(out.glob(".ml-export-*"))


def test_support_mismatch(published):
    _, evidence, _, _, out, _ = published
    rows = pq.read_table(evidence).to_pylist()
    write_rows(evidence, rows[:1], CANDIDATE_PATHS)
    with pytest.raises(PipelineError, match="aggregate"):
        ml.export_ml_topological(*published)
    assert not (out / ml.FILENAME).exists()


@pytest.mark.parametrize("damage", ["missing", "duplicate", "key", "nonfinite"])
def test_feature_keys_and_finiteness(published, damage):
    _, _, features, _, out, _ = published
    with features.open(newline="") as f:
        reader = csv.DictReader(f)
        columns, rows = reader.fieldnames, list(reader)
    if damage == "missing":
        rows = []
    elif damage == "duplicate":
        rows += rows
    elif damage == "key":
        rows[0]["asn_high"] = "4"
    else:
        rows[0][FEATURE_NAMES[0]] = "nan"
    with features.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=columns)
        writer.writeheader()
        writer.writerows(rows)
    marker = features.with_suffix(".manifest.json")
    manifest = read_json(marker)
    manifest["output"].update(sha256=sha256_file(features), size_bytes=features.stat().st_size)
    manifest["candidate_rows"] = len(rows)
    write_json(marker, manifest)
    with pytest.raises(PipelineError):
        ml.export_ml_topological(*published)
    assert not (out / ml.FILENAME).exists()


def test_duplicate_candidates_rejected(published):
    candidates = published[0]
    table = pq.read_table(candidates)
    pq.write_table(pa.concat_tables([table, table]), candidates)
    with pytest.raises(PipelineError, match="Duplicate"):
        ml.export_ml_topological(*published)


def test_manifest_failure_retry(published, monkeypatch):
    original = ml.write_json
    out = published[4]
    def fail(path, value):
        if path.name == "ml_topological_candidates.manifest.json":
            raise OSError("synthetic failure")
        return original(path, value)
    monkeypatch.setattr(ml, "write_json", fail)
    with pytest.raises(OSError, match="synthetic"):
        ml.export_ml_topological(*published)
    data = (out / ml.FILENAME).read_bytes()
    assert not (out / "ml_topological_candidates.manifest.json").exists()
    monkeypatch.setattr(ml, "write_json", original)
    assert ml.export_ml_topological(*published)["status"] == "COMPLETE"
    assert (out / ml.FILENAME).read_bytes() == data


def test_completed_tamper_refused(published):
    ml.export_ml_topological(*published)
    p = published[4] / ml.FILENAME
    p.write_text("tampered")
    with pytest.raises(PipelineError, match="refusing overwrite"):
        ml.export_ml_topological(*published)
    assert p.read_text() == "tampered"


def test_cli_help():
    result = CliRunner().invoke(app, ["export-ml-topological", "--help"])
    assert result.exit_code == 0 and "--evidence" in result.stdout


def test_unknown_evidence_key(published):
    p = published[1]
    rows = pq.read_table(p).to_pylist()
    rows[0]["asn_high"] = 4
    write_rows(p, rows, CANDIDATE_PATHS)
    with pytest.raises(PipelineError, match="unknown candidate"):
        ml.export_ml_topological(*published)


def test_utc_window_rejected(published):
    p = published[1]
    rows = pq.read_table(p).to_pylist()
    rows[0]["event_time"] = published[-1].sources.ripe_ris.updates_end
    write_rows(p, rows, CANDIDATE_PATHS)
    with pytest.raises(PipelineError, match="UTC observation window"):
        ml.export_ml_topological(*published)


def test_one_interval_and_output_row_validation(published):
    candidates, evidence, features, topology, out, config = published
    rows = pq.read_table(evidence).to_pylist()
    rows[1]["event_time"] = rows[0]["event_time"]
    write_rows(evidence, rows, CANDIDATE_PATHS)
    metadata = pq.read_table(candidates).to_pylist()
    metadata[0]["last_seen"] = metadata[0]["first_seen"]
    write_rows(candidates, metadata, CANDIDATES)
    # New synthetic feature publication; canonical calculations unchanged.
    new_features = features.parent.parent / "one-interval-features"
    extract_topological_features(topology, candidates, new_features, config)
    ml.export_ml_topological(candidates, evidence, new_features / features.name, topology, out, config)
    assert ml.validate_ml_csv(out / ml.FILENAME, config) == 1
    row = next(csv.DictReader((out / ml.FILENAME).open()))
    assert row["distinct_interval_count"] == "1" and row["recurrence_status"] == "one_interval"


def test_no_overwrite_unowned_csv(published):
    out = published[4]
    out.mkdir()
    (out / ml.FILENAME).write_text("unowned")
    with pytest.raises(PipelineError, match="Unowned"):
        ml.export_ml_topological(*published)
    assert (out / ml.FILENAME).read_text() == "unowned"
