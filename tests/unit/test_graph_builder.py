"""Canonical graph and fail-closed publication/provenance regression tests."""

import bz2
from datetime import timedelta

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from dfoh.exceptions import PipelineError
from dfoh.graph import builder
from dfoh.graph.builder import TOPOLOGY_EDGES, build_topology
from dfoh.graph.contracts import load_topology_edges
from dfoh.ingestion.caida import parse_caida
from dfoh.ingestion.historical_updates import (
    historical_output_directory,
    output_entry,
    validate_output,
)
from dfoh.ingestion.manifest import read_json, sha256_file, write_json
from dfoh.ingestion.rib_compact import EDGE
from dfoh.ingestion.ripe_ris import build_ris_file_url
from dfoh.preprocessing.schemas import BASELINE, EDGES, ROUTES, write_rows
from tests.unit.test_historical_updates import cache_source, prepare_history


def prepare_caida(config, pairs=((1, 2), (8, 9))):
    cfg = config.sources.caida
    raw = config.paths.raw / "caida" / str(cfg.snapshot_date) / cfg.relationships_file
    raw.parent.mkdir(parents=True, exist_ok=True)
    raw.write_bytes(bz2.compress("".join(f"{a}|{b}|-1\n" for a, b in pairs).encode()))
    write_json(raw.parent / "manifest.json", {"files": {raw.name: {
        "original_url": cfg.base_url + raw.name, "byte_size": raw.stat().st_size,
        "sha256": sha256_file(raw),
    }}})
    baseline = config.paths.processed / str(config.run.detection_date) / "baseline_edges.parquet"
    parse_caida(raw, cfg.snapshot_date, raw.parent / "relationships.parquet", baseline, 2)
    return baseline


def prepare_rib(config, tmp_path, pairs=((1, 2), (2, 3))):
    tmp_path.mkdir(parents=True, exist_ok=True)
    rib = tmp_path / "compact" / "edges.parquet"
    write_rows(rib, [
        dict(asn_low=a, asn_high=b, observation_count=7,
             seen_low_to_high=True, seen_high_to_low=False,
             unique_peer_count=2, origin_adjacent_count=4)
        for a, b in pairs
    ], EDGE, 2)
    marker = rib.parent / "dataset_manifest.json"
    ris = config.sources.ripe_ris
    raw = config.paths.raw / "ripe-ris" / ris.collector / str(config.run.detection_date) / ris.rib_file
    cache_source(raw, build_ris_file_url(ris.base_url, raw.name))
    manifest = {
        "status": "COMPLETE", "source_path": str(raw.resolve()),
        "source_sha256": sha256_file(raw), "config_schema_fingerprint": "b" * 64,
        "outputs": {"edges": {
            "path": rib.name, "rows": len(pairs), "size_bytes": rib.stat().st_size,
            "sha256": sha256_file(rib),
        }},
    }
    write_json(marker, manifest)
    write_json(rib.parent / "_compact.json", manifest)
    return rib


def graph_inputs(config, monkeypatch):
    baseline = prepare_caida(config)
    manifest = prepare_history(config, monkeypatch)
    history = historical_output_directory(config) / "historical_observed_edges.parquet"
    return baseline, history, manifest


@pytest.mark.parametrize("with_rib", [False, True])
def test_union_order_dedup_and_typed_loading(config, tmp_path, monkeypatch, with_rib):
    baseline, history, _ = graph_inputs(config, monkeypatch)
    rib = prepare_rib(config, tmp_path / "rib-fixture") if with_rib else None
    target = tmp_path / "topology_edges.parquet"
    before = {p: sha256_file(p) for p in (baseline, history)}
    result = build_topology(baseline, history, target, config, rib_edges=rib)
    table = load_topology_edges(target)
    assert table.schema.equals(TOPOLOGY_EDGES, check_metadata=True)
    assert table.to_pylist() == [dict(asn_low=a, asn_high=b) for a, b in [(1, 2), (2, 3), (3, 4), (8, 9)]]
    assert result["output"]["rows"] == 4
    assert result["sources"]["historical_updates"]["status"] == "COMPLETE"
    assert before == {p: sha256_file(p) for p in before}
    with pytest.raises(PipelineError, match="overwrite"):
        build_topology(baseline, history, target, config, rib_edges=rib)


@pytest.mark.parametrize("with_rib", [False, True])
def test_no_history_modes(config, tmp_path, with_rib):
    config.sources.ripe_ris.historical_update_days = 0
    baseline = prepare_caida(config)
    rib = prepare_rib(config, tmp_path / "rib-fixture") if with_rib else None
    target = tmp_path / "topology_edges.parquet"
    build_topology(baseline, None, target, config, rib_edges=rib)
    assert load_topology_edges(target).num_rows == (3 if with_rib else 2)


@pytest.mark.parametrize("damage", [
    "upper", "before_lower", "after_upper", "collector", "archive", "route_link",
    "route_hash", "route_identifier", "raw_hash", "manifest", "window", "coverage", "output_hash",
])
def test_rejects_bad_history_before_publication(config, tmp_path, monkeypatch, damage):
    baseline, history, manifest = graph_inputs(config, monkeypatch)
    output = history.parent
    if damage in {"upper", "before_lower", "after_upper", "collector", "archive", "route_link"}:
        rows = pq.read_table(history).to_pylist()
        if damage == "upper":
            rows[0]["event_time"] = config.sources.ripe_ris.updates_start
        elif damage == "before_lower":
            rows[0]["event_time"] -= timedelta(microseconds=1)
        elif damage == "after_upper":
            rows[0]["event_time"] = config.sources.ripe_ris.updates_start + timedelta(seconds=1)
        elif damage == "collector":
            rows[0]["collector"] = "rrc01"
        elif damage == "archive":
            rows[0]["source_file"] = "updates.20240415.0000.gz"
        else:
            rows[0]["observation_id"] = "unlinked"
        write_rows(history, rows, EDGES, 2)
        manifest["outputs"]["edges"] = output_entry(history, EDGES, 2)
    elif damage in {"route_hash", "route_identifier"}:
        path = output / "historical_routes.parquet"
        rows = pq.read_table(path).to_pylist()
        rows[0]["source_sha256" if damage == "route_hash" else "observation_id"] = "bad"
        write_rows(path, rows, ROUTES, 2)
        manifest["outputs"]["routes"] = output_entry(path, ROUTES, 2)
    elif damage == "raw_hash":
        from pathlib import Path
        Path(manifest["sources"][0]["path"]).write_bytes(b"tampered")
    elif damage == "manifest":
        manifest["status"] = "RUNNING"
    elif damage == "window":
        manifest["window_end_exclusive"] = "2024-04-16T00:00:00+00:00"
    elif damage == "coverage":
        manifest["coverage"]["coverage_percentage"] = 0
    else:
        manifest["outputs"]["edges"]["sha256"] = "bad"
    write_json(output / "historical_updates_manifest.json", manifest)
    target = tmp_path / "topology_edges.parquet"
    with pytest.raises(PipelineError):
        build_topology(baseline, history, target, config)
    assert not target.exists()
    assert not target.with_suffix(".manifest.json").exists()


@pytest.mark.parametrize("damage", ["date", "filename", "checksum", "publication"])
def test_caida_identity(config, tmp_path, damage):
    config.sources.ripe_ris.historical_update_days = 0
    baseline = prepare_caida(config)
    if damage == "publication":
        write_json(baseline.parent / "dataset_manifest.json", {"schema_version": "2.0.0", "datasets": []})
    else:
        rows = pq.read_table(baseline).to_pylist()
        if damage == "date":
            rows[0]["snapshot_date"] += timedelta(days=1)
        elif damage == "filename":
            rows[0]["source_file"] = "wrong.bz2"
        else:
            rows[0]["source_sha256"] = "bad"
        write_rows(baseline, rows, BASELINE, 2)
    with pytest.raises(PipelineError, match="CAIDA"):
        build_topology(baseline, None, tmp_path / "topology.parquet", config)


@pytest.mark.parametrize("damage", ["source", "snapshot", "collector", "checksum", "incomplete"])
def test_rib_provenance(config, tmp_path, damage):
    config.sources.ripe_ris.historical_update_days = 0
    baseline = prepare_caida(config)
    rib = prepare_rib(config, tmp_path / "rib-fixture")
    marker = rib.parent / "dataset_manifest.json"
    manifest = read_json(marker)
    if damage == "source":
        manifest.pop("source_path")
    elif damage == "snapshot":
        manifest["source_path"] = manifest["source_path"].replace("20240415.0000", "20240415.0800")
    elif damage == "collector":
        manifest["source_path"] = manifest["source_path"].replace("rrc00", "rrc01")
    elif damage == "checksum":
        manifest["source_sha256"] = "bad"
    else:
        manifest["status"] = "RUNNING"
    write_json(marker, manifest)
    write_json(rib.parent / "_compact.json", manifest)
    with pytest.raises(PipelineError):
        build_topology(baseline, None, tmp_path / "topology.parquet", config, rib_edges=rib)


def test_collision_and_history_mode_checks(config, tmp_path):
    config.sources.ripe_ris.historical_update_days = 0
    baseline = prepare_caida(config)
    before = sha256_file(baseline)
    with pytest.raises(PipelineError, match="collision"):
        build_topology(baseline, None, baseline, config)
    with pytest.raises(PipelineError, match="Historical input"):
        build_topology(baseline, tmp_path / "history.parquet", tmp_path / "topology.parquet", config)
    assert sha256_file(baseline) == before


def test_empty_history_and_incomplete_consumer(config, tmp_path, monkeypatch):
    baseline = prepare_caida(config)
    prepare_history(config, monkeypatch, [])
    history = historical_output_directory(config) / "historical_observed_edges.parquet"
    target = tmp_path / "topology.parquet"
    result = build_topology(baseline, history, target, config)
    assert load_topology_edges(target).num_rows == 2
    result["status"] = "RUNNING"
    write_json(target.with_suffix(".manifest.json"), result)
    with pytest.raises(PipelineError, match="Incomplete"):
        load_topology_edges(target)


@pytest.mark.parametrize("damage", ["duplicate", "unsorted", "tampered"])
def test_consumer_rejects_bad_output(config, tmp_path, damage):
    config.sources.ripe_ris.historical_update_days = 0
    baseline = prepare_caida(config)
    target = tmp_path / "topology.parquet"
    result = build_topology(baseline, None, target, config)
    rows = pq.read_table(target).to_pylist()
    if damage == "duplicate":
        rows += rows[-1:]
    elif damage == "unsorted":
        rows.reverse()
    else:
        target.write_bytes(b"bad")
        with pytest.raises((PipelineError, pa.ArrowInvalid)):
            load_topology_edges(target)
        return
    write_rows(target, rows, TOPOLOGY_EDGES, 2)
    result["output"] = output_entry(target, TOPOLOGY_EDGES, 2)
    write_json(target.with_suffix(".manifest.json"), result)
    with pytest.raises(PipelineError, match="sorted"):
        load_topology_edges(target)


def test_output_entry_identity(config, tmp_path):
    baseline = prepare_caida(config)
    entry = output_entry(baseline, BASELINE, 2)
    entry["rows"] += 1
    with pytest.raises(PipelineError):
        validate_output(baseline, entry, BASELINE, 2)


def test_missing_historical_manifest(config, tmp_path, monkeypatch):
    baseline, history, _ = graph_inputs(config, monkeypatch)
    (history.parent / "historical_updates_manifest.json").unlink()
    with pytest.raises(PipelineError, match="historical publication"):
        build_topology(baseline, history, tmp_path / "topology.parquet", config)


@pytest.mark.parametrize("damage", ["collector", "interval", "coverage", "caida", "history"])
def test_loader_manifest_consistency(config, tmp_path, monkeypatch, damage):
    baseline, history, _ = graph_inputs(config, monkeypatch)
    target = tmp_path / "topology.parquet"
    manifest = build_topology(baseline, history, target, config)
    if damage == "collector":
        manifest["collector"] = "rrc01"
    elif damage == "interval":
        manifest["window_start"] = manifest["window_end_exclusive"]
    elif damage == "coverage":
        manifest["coverage"] = None
    elif damage == "caida":
        manifest["sources"]["caida"]["snapshot_date"] = "2024-05-01"
    else:
        manifest["sources"]["historical_updates"]["status"] = "RUNNING"
    write_json(target.with_suffix(".manifest.json"), manifest)
    with pytest.raises(PipelineError):
        load_topology_edges(target)


@pytest.mark.parametrize("damage", ["edge", "missing"])
def test_caida_derivation_rejects_changed_edges_without_manifest(config, tmp_path, damage):
    config.sources.ripe_ris.historical_update_days = 0
    baseline = prepare_caida(config)
    assert not (baseline.parent / "dataset_manifest.json").exists()
    rows = pq.read_table(baseline).to_pylist()
    source_metadata = {key: rows[0][key] for key in (
        "snapshot_date", "source", "source_file", "source_sha256",
    )}
    if damage == "edge":
        rows[0].update(asn1=1, asn2=3, asn_low=1, asn_high=3)
        assert all(rows[0][key] == value for key, value in source_metadata.items())
    else:
        rows.pop()
    write_rows(baseline, rows, BASELINE, 2)
    before = sha256_file(baseline)
    destination = tmp_path / "topology.parquet"
    with pytest.raises(PipelineError, match="raw-source derivation"):
        build_topology(baseline, None, destination, config)
    assert sha256_file(baseline) == before
    assert not destination.exists()
    assert not destination.with_suffix(".manifest.json").exists()


@pytest.mark.parametrize("tamper", [False, True])
@pytest.mark.parametrize("manifest_format", ["list", "dict"])
def test_caida_manifest_workflow_preserved(config, tmp_path, monkeypatch, tamper, manifest_format):
    config.sources.ripe_ris.historical_update_days = 0
    baseline = prepare_caida(config)
    manifest = {
        "schema_version": "2.0.0", "datasets": [{
            "logical_dataset_name": "baseline_edges", "relative_path": baseline.name,
            "schema_version": "2.0.0", "sha256": sha256_file(baseline),
            "row_count": 2, "byte_size": baseline.stat().st_size,
        }],
    }
    if manifest_format == "dict":
        entry = manifest["datasets"][0]
        del entry["logical_dataset_name"]
        manifest = {"status": "COMPLETE", "datasets": {"baseline_edges": entry}}
    write_json(baseline.parent / "dataset_manifest.json", manifest)

    def unexpected_rederivation(*args, **kwargs):
        raise AssertionError("A valid manifest must retain its existing validation workflow")

    monkeypatch.setattr(builder, "parse_caida", unexpected_rederivation)
    destination = tmp_path / "topology.parquet"
    if tamper:
        rows = pq.read_table(baseline).to_pylist()
        rows[0].update(asn1=1, asn2=3, asn_low=1, asn_high=3)
        write_rows(baseline, rows, BASELINE, 2)
        with pytest.raises(PipelineError, match="publication identity"):
            build_topology(baseline, None, destination, config)
        assert not destination.exists()
    else:
        build_topology(baseline, None, destination, config)
        assert load_topology_edges(destination).num_rows == 2


@pytest.mark.parametrize("source", ["caida", "rib", "historical"])
@pytest.mark.parametrize("pair,accepted", [
    ((0, 1), False),
    ((1, 23456), False),
    ((1, 65535), False),
    ((1, 4294967295), False),
    ((1, 2), True),
    ((64512, 65534), True),
    ((4200000000, 4294967294), True),
])
def test_topology_asn_policy_for_every_source(config, tmp_path, monkeypatch, source, pair, accepted):
    # Exercise the graph's domain rule independently of optional ingestion filters.
    config.filters.drop_private_asns = False
    config.filters.drop_reserved_asns = False
    config.sources.ripe_ris.historical_update_days = 1 if source == "historical" else 0
    baseline = prepare_caida(config, pairs=[pair]) if source == "caida" else prepare_caida(config)
    rib = prepare_rib(config, tmp_path / "rib-fixture", pairs=[pair]) if source == "rib" else None
    history = None
    if source == "historical":
        prepare_history(config, monkeypatch, [{"as_path_raw": f"{pair[0]} {pair[1]}"}])
        history = historical_output_directory(config) / "historical_observed_edges.parquet"
        assert pq.ParquetFile(history).metadata.num_rows == 1
    destination = tmp_path / "topology.parquet"
    if accepted:
        build_topology(baseline, history, destination, config, rib_edges=rib)
        assert dict(asn_low=pair[0], asn_high=pair[1]) in load_topology_edges(destination).to_pylist()
    else:
        with pytest.raises(PipelineError, match="Reserved or invalid topology ASN"):
            build_topology(baseline, history, destination, config, rib_edges=rib)
        assert not destination.exists()
        assert not destination.with_suffix(".manifest.json").exists()


@pytest.mark.parametrize("pair", [(-1, 1), (1, 4294967296)])
def test_topology_asn_range_policy(pair):
    with pytest.raises(PipelineError, match="Reserved or invalid topology ASN"):
        builder._validate_topology_pair(*pair)


def test_loader_rejects_reserved_asn_even_with_matching_output_hash(config, tmp_path):
    config.sources.ripe_ris.historical_update_days = 0
    baseline = prepare_caida(config)
    destination = tmp_path / "topology.parquet"
    manifest = build_topology(baseline, None, destination, config)
    write_rows(destination, [dict(asn_low=0, asn_high=1)], TOPOLOGY_EDGES, 2)
    manifest["output"] = output_entry(destination, TOPOLOGY_EDGES, 2)
    write_json(destination.with_suffix(".manifest.json"), manifest)
    with pytest.raises(PipelineError, match="Reserved or invalid topology ASN"):
        load_topology_edges(destination)
