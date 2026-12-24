import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from dfoh.exceptions import PipelineError
from dfoh.graph.contracts import (
    load_baseline_edges,
    load_candidate_edges,
    load_candidate_paths,
    load_observed_edges,
)
from dfoh.ingestion.manifest import read_json, sha256_file, utc_now
from dfoh.ingestion.pipeline import Pipeline
from dfoh.preprocessing.quality import validate_outputs
from dfoh.preprocessing.schemas import dataset_files


def local_run(config, fixtures):
    pipeline = Pipeline(config)
    report = pipeline.run(
        fixture_caida=fixtures / "caida_as_rel_sample.txt",
        fixture_mrt=[(fixtures / "mrt_records_sample.jsonl", "update")],
    )
    return pipeline, report


def test_pipeline_twice(config, fixtures):
    pipeline, report = local_run(config, fixtures)
    assert all(path.exists() for path in pipeline.outputs.values())
    candidates = load_candidate_edges(pipeline.outputs["new_link_candidates"]).to_pylist()
    assert len(candidates) == 1
    row = candidates[0]
    assert (row["asn_low"], row["asn_high"]) == (2, 3)
    assert row["observation_count"] == 2
    assert (
        row["unique_prefix_count"]
        == row["unique_origin_count"]
        == row["unique_peer_count"]
        == row["unique_path_count"]
        == 2
    )
    assert row["is_bidirectional"] and row["seen_low_to_high"] and row["seen_high_to_low"]
    assert row["origin_adjacent_count"] == 1
    assert load_baseline_edges(pipeline.outputs["baseline_edges"]).num_rows == 3
    assert load_observed_edges(pipeline.outputs["observed_edges"]).num_rows == 4
    assert load_candidate_paths(pipeline.outputs["candidate_paths"]).num_rows == 2
    assert report["total_mrt_records"] == 5
    assert report["accepted_paths"] == 3
    assert report["rejected_paths"] == 1
    assert report["withdrawals"] == 1
    assert report["rejection_counts_by_reason"] == {"private_asn": 1}
    manifest = read_json(pipeline.manifest_path)
    for item in manifest["datasets"]:
        assert sha256_file(pipeline.manifest_path.parent / item["relative_path"]) == item["sha256"]
    hashes = {name: sha256_file(path) for name, path in pipeline.outputs.items()}
    times = {name: path.stat().st_mtime_ns for name, path in pipeline.outputs.items()}
    second, second_report = local_run(config, fixtures)
    assert hashes == {name: sha256_file(path) for name, path in second.outputs.items()}
    assert times == {name: path.stat().st_mtime_ns for name, path in second.outputs.items()}
    assert second_report["candidate_edge_count"] == 1
    validate_outputs(second.outputs, second.manifest_path, config)
    # Detect externally modified outputs rather than trusting their filenames.
    second.outputs["candidate_paths"].write_bytes(b"broken")
    with pytest.raises(pa.ArrowInvalid):
        validate_outputs(second.outputs, second.manifest_path, config)


def test_failed_report(config, fixtures):
    pipeline = Pipeline(config)
    with pytest.raises(FileNotFoundError):
        pipeline.run(fixture_caida=fixtures / "absent.txt", fixture_mrt=[])
    assert read_json(pipeline.report_path)["status"] == "failed"
    with pytest.raises(PipelineError, match="fixture-only"):
        pipeline.run()


def test_checkpoint_recompute(config, fixtures):
    pipeline, _ = local_run(config, fixtures)
    old = sha256_file(pipeline.outputs["observed_edges"])
    dataset_files(pipeline.outputs["observed_edges"])[0].write_bytes(b"corrupt")
    new, _ = local_run(config, fixtures)
    assert sha256_file(new.outputs["observed_edges"]) == old
    assert pq.read_table(new.outputs["candidate_paths"]).num_rows == 2


def test_standalone_report_restores_checkpoint_metrics(config, fixtures):
    pipeline, original = local_run(config, fixtures)
    fresh = Pipeline(config)
    assert fresh.metrics == {}
    report = fresh.finish(utc_now())
    for key in (
        "total_mrt_records",
        "accepted_paths",
        "rejected_paths",
        "rejection_counts_by_reason",
    ):
        assert report[key] == original[key]
    assert report["candidate_edge_count"] == 1
    # Ancillary CAIDA quality evidence must exist for checkpoint reuse.
    quality = pipeline.interim / "caida_quality.json"
    quality.unlink()
    fresh.parse_caida(fixtures / "caida_as_rel_sample.txt")
    assert quality.is_file()
