"""Real project publications -> immutable graph -> candidate CSV -> typed validation."""

import csv
import math
from datetime import timedelta

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import yaml
from typer.testing import CliRunner

from dfoh.cli import app
from dfoh.exceptions import PipelineError
from dfoh.features.dataset import (
    CSV_COLUMNS,
    candidate_identifier,
    extract_topological_features,
    validate_feature_dataset,
)
from dfoh.features.topological import FEATURE_NAMES, FeatureComputer, TopologyGraph
from dfoh.graph.builder import build_topology
from dfoh.ingestion.manifest import read_json, sha256_file, write_json
from dfoh.preprocessing.schemas import CANDIDATES, write_rows
from tests.unit.test_graph_builder import prepare_caida
from tests.unit.test_topological_features import PATH_DELTA, PATH_EDGES


def candidate_row(config, low, high):
    stamp = config.sources.ripe_ris.updates_start + timedelta(seconds=1)
    return dict(
        detection_date=config.run.detection_date, asn_low=low, asn_high=high,
        first_seen=stamp, last_seen=stamp, observation_count=1,
        unique_prefix_count=1, unique_origin_count=1, unique_peer_count=1,
        unique_path_count=1, unique_observation_count=1, origin_adjacent_count=1,
        seen_low_to_high=True, seen_high_to_low=False, is_bidirectional=False,
        baseline_snapshot=config.sources.caida.snapshot_date,
        baseline_source="CAIDA serial-1 inferred topology",
        baseline_file=config.sources.caida.relationships_file,
        pipeline_run_id=config.run.run_id,
    )


def inputs(config, tmp_path, pairs=((1, 3), (1, 99), (1, 2))):
    config.sources.ripe_ris.historical_update_days = 0
    baseline = prepare_caida(config, pairs=PATH_EDGES)
    run = config.paths.processed / str(config.run.detection_date) / config.run.run_id
    topology = run / "topology_edges.parquet"
    build_topology(baseline, None, topology, config)
    candidates = tmp_path / "candidates.parquet"
    write_rows(candidates, [candidate_row(config, *pair) for pair in pairs], CANDIDATES, 2)
    return topology, candidates


def test_end_to_end_complete_18_column_csv_and_input_preservation(config, tmp_path):
    topology, candidates = inputs(config, tmp_path)
    before = {p: sha256_file(p) for p in tmp_path.rglob("*") if p.is_file()}
    output = tmp_path / "feature-output"
    manifest = extract_topological_features(topology, candidates, output, config)
    path = output / "topological_features.csv"
    assert validate_feature_dataset(path) == manifest
    with path.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        assert reader.fieldnames == list(CSV_COLUMNS)
        rows = list(reader)
    assert len(rows) == manifest["candidate_rows"] == 3
    assert manifest["reference"]["representation"] == "before_minus_after"
    assert manifest["feature_specification"] == "dfoh-delta18-v2"
    assert manifest["feature_column_count"] == 18
    assert manifest["labels"] is None
    assert len(CSV_COLUMNS) == 21
    keys = [(int(r["asn_low"]), int(r["asn_high"])) for r in rows]
    assert keys == [(1, 2), (1, 3), (1, 99)]
    assert len(set(r["candidate_id"] for r in rows)) == 3
    assert all(len(r) == 21 for r in rows)
    assert all(math.isfinite(float(r[name])) for r in rows for name in FEATURE_NAMES)
    # Independent hand arithmetic from path + chord, not implementation-generated expected values.
    assert tuple(float(rows[1][name]) for name in FEATURE_NAMES) == pytest.approx(PATH_DELTA)
    assert rows[1]["candidate_id"] == candidate_identifier(
        config.run.run_id, str(config.run.detection_date), 1, 3,
    )
    assert manifest["before_fallback_counts"] == {"disconnected_before": 1, "missing_endpoint": 1}
    assert manifest["preexisting_candidate_edges"] == 1
    assert manifest["code"]["revision"] is not None
    assert all(sha256_file(p) == digest for p, digest in before.items())

    second = tmp_path / "second-output"
    extract_topological_features(topology, candidates, second, config)
    assert path.read_bytes() == (second / path.name).read_bytes()
    snapshot = path.read_bytes()
    with pytest.raises(PipelineError, match="overwrite"):
        extract_topological_features(topology, candidates, output, config)
    assert path.read_bytes() == snapshot


def test_existing_rib_inclusive_candidate_times_do_not_change_topological_values(config, tmp_path):
    topology, candidates = inputs(config, tmp_path, pairs=((1, 3),))
    original = tmp_path / "ordinary"
    extract_topological_features(topology, candidates, original, config)
    rows = pq.read_table(candidates).to_pylist()
    rows[0]["first_seen"] = config.sources.ripe_ris.updates_start - timedelta(hours=8)
    rows[0]["observation_count"] = 20
    rows[0]["unique_observation_count"] = 20
    write_rows(candidates, rows, CANDIDATES, 2)
    write_json(candidates.parent / "candidate_time_provenance.json", {
        "status": "COMPLETE", "source_run_id": config.run.run_id,
        "candidate_sha256": sha256_file(candidates), "sources": [{
            "record_type": "rib", "source_sha256": "a" * 64,
            "snapshot_time": config.sources.ripe_ris.updates_start.isoformat(),
            "window_start": rows[0]["first_seen"].isoformat(),
            "window_end_exclusive": config.sources.ripe_ris.updates_start.isoformat(),
        }],
    })
    inclusive = tmp_path / "rib-inclusive"
    extract_topological_features(topology, candidates, inclusive, config)
    assert (original / "topological_features.csv").read_bytes() == (
        inclusive / "topological_features.csv"
    ).read_bytes()


def test_empty_candidates_publish_header_and_zero_rows(config, tmp_path):
    topology, candidates = inputs(config, tmp_path, pairs=())
    manifest = extract_topological_features(topology, candidates, tmp_path / "out", config)
    assert manifest["candidate_rows"] == 0
    assert validate_feature_dataset(tmp_path / "out/topological_features.csv")["candidate_rows"] == 0


@pytest.mark.parametrize("damage", ["duplicate", "run", "date", "time", "baseline", "reserved", "publication"])
def test_bad_candidate_input_rejected_without_completed_output(config, tmp_path, damage):
    topology, candidates = inputs(config, tmp_path, pairs=((1, 3),))
    rows = pq.read_table(candidates).to_pylist()
    if damage == "duplicate":
        rows += rows
    elif damage == "run":
        rows[0]["pipeline_run_id"] = "other-run"
    elif damage == "date":
        rows[0]["detection_date"] += timedelta(days=1)
    elif damage == "time":
        rows[0]["last_seen"] = config.sources.ripe_ris.updates_end
    elif damage == "baseline":
        rows[0]["baseline_snapshot"] += timedelta(days=1)
    elif damage == "reserved":
        rows[0]["asn_low"] = 0
    else:
        write_json(candidates.parent / "known_topology.manifest.json", {"candidate_sha256": "bad"})
    if damage == "duplicate":
        # Bypass the safe writer deliberately to exercise corrupt external input.
        pq.write_table(pa.Table.from_pylist(rows, schema=CANDIDATES), candidates)
    else:
        write_rows(candidates, rows, CANDIDATES, 2)
    with pytest.raises((PipelineError, ValueError)):
        extract_topological_features(topology, candidates, tmp_path / "out", config)
    assert not (tmp_path / "out/topological_features.manifest.json").exists()


def test_duplicate_candidates_across_published_parts_rejected(config, tmp_path):
    topology, candidates = inputs(config, tmp_path, pairs=((1, 3),))
    rows = pq.read_table(candidates).to_pylist()
    directory = tmp_path / "candidate-parts"
    entries = []
    for index in range(2):
        part = directory / f"part-{index}.parquet"
        write_rows(part, rows, CANDIDATES, 2)
        entries.append(dict(path=part.name, rows=1, sha256=sha256_file(part)))
    write_json(directory / "_dataset.json", dict(schema_version="2.0.0", parts=entries))
    with pytest.raises(PipelineError, match="Duplicate"):
        extract_topological_features(topology, directory, tmp_path / "out", config)


@pytest.mark.parametrize("damage", ["cutoff", "incomplete", "tampered", "collision"])
def test_invalid_topology_and_collision_fail_closed(config, tmp_path, damage):
    topology, candidates = inputs(config, tmp_path, pairs=((1, 3),))
    output = tmp_path / "out"
    if damage == "cutoff":
        config.sources.ripe_ris.historical_update_days = 1
    elif damage == "incomplete":
        marker = topology.with_suffix(".manifest.json")
        manifest = read_json(marker)
        manifest["status"] = "RUNNING"
        write_json(marker, manifest)
    elif damage == "tampered":
        topology.write_bytes(b"corrupt")
    else:
        # A dataset input cannot contain feature outputs.
        directory = tmp_path / "candidate-parts"
        part = directory / "part.parquet"
        write_rows(part, pq.read_table(candidates).to_pylist(), CANDIDATES, 2)
        write_json(directory / "_dataset.json", dict(schema_version="2.0.0", parts=[
            dict(path=part.name, rows=1, sha256=sha256_file(part)),
        ]))
        candidates, output = directory, directory
    with pytest.raises((PipelineError, OSError, ValueError, pa.ArrowInvalid)) as caught:
        extract_topological_features(topology, candidates, output, config)
    assert isinstance(caught.value, (PipelineError, OSError, ValueError, pa.ArrowInvalid))
    assert not (output / "topological_features.manifest.json").exists()


@pytest.mark.parametrize("damage", ["incomplete", "hash", "nan", "inf", "columns", "lost_row", "identity", "old_version", "sign"])
def test_consumer_rejects_bad_features(config, tmp_path, damage):
    topology, candidates = inputs(config, tmp_path, pairs=((1, 3),))
    out = tmp_path / "out"
    manifest = extract_topological_features(topology, candidates, out, config)
    path = out / "topological_features.csv"
    marker = path.with_suffix(".manifest.json")
    if damage == "incomplete":
        manifest["status"] = "RUNNING"
    elif damage == "old_version":
        manifest["feature_specification"] = "dfoh-delta18-v1"
    elif damage == "sign":
        manifest["reference"]["representation"] = "after_minus_before"
    elif damage == "hash":
        path.write_text("bad", encoding="utf-8")
    else:
        with path.open(newline="", encoding="utf-8") as handle:
            reader = csv.reader(handle)
            data = list(reader)
        if damage in {"nan", "inf"}:
            data[1][3] = damage
        elif damage == "columns":
            data[0][3], data[0][4] = data[0][4], data[0][3]
        elif damage == "lost_row":
            data.pop()
        else:
            data[1][0] = "wrong-candidate-id"
        with path.open("w", newline="", encoding="utf-8") as handle:
            csv.writer(handle, lineterminator="\n").writerows(data)
        # Recomputed bytes cannot bypass schema, finite-value, row and ID checks.
        manifest["output"].update(sha256=sha256_file(path), size_bytes=path.stat().st_size)
    write_json(marker, manifest)
    with pytest.raises(PipelineError):
        validate_feature_dataset(path)


def test_failed_after_calculation_never_publishes_complete(config, tmp_path, monkeypatch):
    topology, candidates = inputs(config, tmp_path, pairs=((1, 3),))
    original = FeatureComputer.compute

    def fail(*args):
        raise ValueError("unexpected after calculation failure")

    monkeypatch.setattr(FeatureComputer, "compute", fail)
    with pytest.raises(ValueError, match="after"):
        extract_topological_features(topology, candidates, tmp_path / "out", config)
    assert not (tmp_path / "out/topological_features.manifest.json").exists()
    assert list((tmp_path / "out").iterdir()) == []
    monkeypatch.setattr(FeatureComputer, "compute", original)
    result = extract_topological_features(topology, candidates, tmp_path / "out", config)
    assert result["candidate_rows"] == 1
    assert validate_feature_dataset(tmp_path / "out/topological_features.csv") == result


@pytest.mark.parametrize("failure", ["csv_rename", "manifest_rename", "manifest_write", "validation"])
def test_publication_failure_cleanup_and_retry(config, tmp_path, monkeypatch, failure):
    from pathlib import Path

    from dfoh.features import dataset

    topology, candidates = inputs(config, tmp_path, pairs=((1, 3),))
    output = tmp_path / "out"
    output.mkdir()
    unrelated = output / "other-attempt.tmp"
    unrelated.write_text("not ours")
    replace = Path.replace
    write = dataset.write_json
    validate = dataset.validate_feature_dataset

    def failed_replace(path, target):
        target = Path(target)
        if target.parent == output and (
            (failure == "csv_rename" and target.suffix == ".csv")
            or (failure == "manifest_rename" and target.suffix == ".json")
        ):
            raise OSError("synthetic publication failure")
        return replace(path, target)

    def failed_write(*args, **kwargs):
        if failure == "manifest_write":
            raise OSError("synthetic manifest failure")
        return write(*args, **kwargs)

    def failed_validate(path):
        if failure == "validation":
            raise PipelineError("synthetic validation failure")
        return validate(path)

    monkeypatch.setattr(Path, "replace", failed_replace)
    monkeypatch.setattr(dataset, "write_json", failed_write)
    monkeypatch.setattr(dataset, "validate_feature_dataset", failed_validate)
    with pytest.raises((OSError, PipelineError), match="synthetic"):
        extract_topological_features(topology, candidates, output, config)
    assert list(output.iterdir()) == [unrelated]
    assert unrelated.read_text() == "not ours"
    monkeypatch.setattr(Path, "replace", replace)
    monkeypatch.setattr(dataset, "write_json", write)
    monkeypatch.setattr(dataset, "validate_feature_dataset", validate)
    result = extract_topological_features(topology, candidates, output, config)
    assert validate(output / "topological_features.csv") == result
    preserved = {p: p.read_bytes() for p in output.iterdir()}
    with pytest.raises(PipelineError, match="overwrite"):
        extract_topological_features(topology, candidates, output, config)
    assert all(p.read_bytes() == value for p, value in preserved.items())


def test_cancelled_calculation_cleans_owned_files(config, tmp_path, monkeypatch):
    topology, candidates = inputs(config, tmp_path, pairs=((1, 3),))
    original = FeatureComputer.compute

    def cancelled(*args):
        raise KeyboardInterrupt

    monkeypatch.setattr(FeatureComputer, "compute", cancelled)
    output = tmp_path / "out"
    with pytest.raises(KeyboardInterrupt):
        extract_topological_features(topology, candidates, output, config)
    assert list(output.iterdir()) == []
    monkeypatch.setattr(FeatureComputer, "compute", original)
    assert extract_topological_features(topology, candidates, output, config)["status"] == "COMPLETE"


def test_source_mutation_during_feature_generation_aborts(config, tmp_path, monkeypatch):
    topology, candidates = inputs(config, tmp_path, pairs=((1, 3),))
    original = FeatureComputer.compute

    def change(self, *args):
        result = original(self, *args)
        candidates.write_bytes(b"changed input")
        return result

    monkeypatch.setattr(FeatureComputer, "compute", change)
    with pytest.raises(PipelineError, match="changed during"):
        extract_topological_features(topology, candidates, tmp_path / "out", config)
    assert not (tmp_path / "out/topological_features.manifest.json").exists()


@pytest.mark.parametrize("explicit_candidates", [False, True])
def test_cli_help_and_root_default_paths(config, tmp_path, monkeypatch, explicit_candidates):
    assert CliRunner().invoke(app, ["extract-topological-features", "--help"]).exit_code == 0
    topology, candidates = inputs(config, tmp_path, pairs=((1, 3),))
    cfg = tmp_path / "features.yaml"
    cfg.write_text(yaml.safe_dump(config.model_dump(mode="json")), encoding="utf-8")
    default_candidates = config.paths.processed / str(config.run.detection_date) / "new_link_candidates.parquet"
    default_candidates.write_bytes(candidates.read_bytes())
    monkeypatch.chdir(tmp_path.parent)
    result = CliRunner().invoke(app, [
        "--root", str(tmp_path), "extract-topological-features", "--config", cfg.name,
        *(["--candidates", str(candidates)] if explicit_candidates else []),
    ])
    assert result.exit_code == 0, result.output
    assert validate_feature_dataset(topology.parent / "topological_features.csv")["candidate_rows"] == 1


def test_published_candidate_hash_and_preexisting_outputs(config, tmp_path):
    topology, candidates = inputs(config, tmp_path, pairs=((1, 3),))
    write_json(candidates.parent / "known_topology.manifest.json", {
        "source_run_id": config.run.run_id, "candidate_sha256": sha256_file(candidates),
    })
    out = tmp_path / "out"
    out.mkdir()
    (out / "topological_features.csv.tmp").write_text("existing work", encoding="utf-8")
    with pytest.raises(PipelineError, match="overwrite"):
        extract_topological_features(topology, candidates, out, config)
    assert (out / "topological_features.csv.tmp").read_text() == "existing work"
    manifest = extract_topological_features(topology, candidates, tmp_path / "fresh", config)
    assert "known_topology.manifest.json" in manifest["candidates"]["publications"]


def test_graph_overlay_and_csv_match_same_candidate_set(config, tmp_path):
    topology, candidates = inputs(config, tmp_path, pairs=((3, 4), (1, 4), (2, 4), (5, 6)))
    out = tmp_path / "out"
    extract_topological_features(topology, candidates, out, config)
    graph = TopologyGraph(PATH_EDGES)
    with (out / "topological_features.csv").open(newline="", encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    for row in rows:
        expected = FeatureComputer(graph).compute(int(row["asn_low"]), int(row["asn_high"]))
        assert [float(row[n]) for n in FEATURE_NAMES] == list(expected.values)
