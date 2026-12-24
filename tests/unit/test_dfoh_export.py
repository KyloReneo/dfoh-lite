"""Export recovery preserves observations without inventing missing peer IPs."""


import pyarrow.parquet as pq
import pytest
import yaml
from typer.testing import CliRunner

from dfoh.cli import app
from dfoh.exceptions import PipelineError
from dfoh.ingestion.manifest import read_json, sha256_file, write_json
from dfoh.preprocessing.candidates import detect_candidates
from dfoh.preprocessing.dfoh_export import export_new_edges
from dfoh.preprocessing.edges import build_edges
from dfoh.preprocessing.routes import preprocess_routes
from dfoh.preprocessing.schemas import write_rows
from tests.unit.test_candidate_rib_topology import inputs


def prepare(config, tmp_path, *, private=False):
    baseline, rib, manifest, routes, edges = inputs(config, tmp_path, False)
    value = read_json(manifest)
    value["source_path"] = str(tmp_path / "bview.20240415.0000.gz")
    write_json(manifest, value)
    write_json(rib.parent / "_compact.json", value)
    if private:
        records = [dict(row, record_type="update",
                        as_path_raw=" ".join(str(64512 if n == 4 else n) for n in row["as_path"]))
                   for row in pq.read_table(routes).to_pylist()]
        preprocess_routes(records, routes, tmp_path / "private-rejected.parquet", config)
        build_edges(routes, edges, 2)
    # Preserve a genuine repeated observation through detector and exporter.
    for path in (routes, edges):
        table = pq.read_table(path)
        rows = table.to_pylist()
        write_rows(path, rows + rows, table.schema, 2)
    candidate_dir = tmp_path / "candidates"
    detect_candidates(baseline, edges, routes, candidate_dir / "new_link_candidates.parquet",
                      candidate_dir / "candidate_paths.parquet", config, rib_edges=rib,
                      rib_manifest=manifest, topology=candidate_dir / "known_topology.parquet")
    checkpoint = tmp_path / "state.json"
    write_json(checkpoint, {"routes": {"checksums": {"routes_clean": sha256_file(routes)}},
                            "edges": {"checksums": {"observed_edges": sha256_file(edges)}}})
    return candidate_dir, routes, edges, checkpoint


def test_export_recovers_and_preserves_duplicates(config, tmp_path):
    candidate_dir, routes, edges, checkpoint = prepare(config, tmp_path)
    hashes = {p: sha256_file(p) for p in candidate_dir.glob("*.parquet")}
    out = tmp_path / "export"
    manifest = export_new_edges(candidate_dir, routes, edges, checkpoint, out,
                                expected_candidates=1, expected_evidence=2)
    assert manifest["status"] == "COMPLETE"
    assert manifest["peer_ip_recovered"] == manifest["directed_endpoints_recovered"] == 2
    assert manifest["duplicate_evidence_rows"] == 1
    evidence = pq.read_table(out / "dfoh_new_edge_evidence.parquet").to_pylist()
    assert len(evidence) == 2 and evidence[0] == evidence[1]
    assert evidence[0]["peer_ip"] == "192.0.2.1"
    assert (evidence[0]["left_asn"], evidence[0]["right_asn"]) == (3, 4)
    candidate = pq.read_table(out / "dfoh_new_edges.parquet").to_pylist()[0]
    assert candidate["recurrence_status"] == candidate["classification_status"] == "not_evaluated"
    assert candidate["observation_count"] == 2
    assert not candidate["known_in_caida"] and not candidate["known_in_rib"]
    assert all(sha256_file(p) == value for p, value in hashes.items())
    with pytest.raises(PipelineError, match="already exists"):
        export_new_edges(candidate_dir, routes, edges, checkpoint, out,
                         expected_candidates=1, expected_evidence=2)


@pytest.mark.parametrize("damage", ["hash", "checkpoint", "aggregate", "hop"])
def test_export_rejects_invalid_inputs(config, tmp_path, damage):
    candidate_dir, routes, edges, checkpoint = prepare(config, tmp_path)
    if damage == "hash":
        routes.write_bytes(b"invalid")
    elif damage == "checkpoint":
        write_json(checkpoint, {})
    else:
        name = "new_link_candidates" if damage == "aggregate" else "candidate_paths"
        path = candidate_dir / f"{name}.parquet"
        table = pq.read_table(path)
        rows = table.to_pylist()
        rows[0]["observation_count" if damage == "aggregate" else "candidate_hop"] = 99
        write_rows(path, rows, table.schema, 2)
        manifest = read_json(candidate_dir / "known_topology.manifest.json")
        manifest["candidate_sha256" if damage == "aggregate" else "evidence_sha256"] = sha256_file(path)
        write_json(candidate_dir / "known_topology.manifest.json", manifest)
    out = tmp_path / "export"
    with pytest.raises(PipelineError):
        export_new_edges(candidate_dir, routes, edges, checkpoint, out,
                         expected_candidates=1, expected_evidence=2)
    assert not out.exists()


def test_missing_peer_ip_not_invented(config, tmp_path):
    candidate_dir, routes, edges, checkpoint = prepare(config, tmp_path)
    table = pq.read_table(routes)
    rows = table.to_pylist()
    for row in rows:
        row["peer_ip"] = None
    write_rows(routes, rows, table.schema, 2)
    manifest = read_json(candidate_dir / "known_topology.manifest.json")
    manifest["update_routes_sha256"] = sha256_file(routes)
    write_json(candidate_dir / "known_topology.manifest.json", manifest)
    state = read_json(checkpoint)
    state["routes"]["checksums"]["routes_clean"] = sha256_file(routes)
    write_json(checkpoint, state)
    out = tmp_path / "export"
    result = export_new_edges(candidate_dir, routes, edges, checkpoint, out,
                              expected_candidates=1, expected_evidence=2)
    assert result["peer_ip_recovered"] == 0
    assert all(row["peer_ip"] is None for row in pq.read_table(out / "dfoh_new_edge_evidence.parquet").to_pylist())


def test_multiple_peer_ips_recover_exact_multiset(config, tmp_path):
    candidate_dir, routes, edges, checkpoint = prepare(config, tmp_path)
    table = pq.read_table(routes)
    rows = table.to_pylist()
    rows[-1]["peer_ip"] = "192.0.2.99"
    write_rows(routes, rows, table.schema, 2)
    manifest = read_json(candidate_dir / "known_topology.manifest.json")
    manifest["update_routes_sha256"] = sha256_file(routes)
    write_json(candidate_dir / "known_topology.manifest.json", manifest)
    state = read_json(checkpoint)
    state["routes"]["checksums"]["routes_clean"] = sha256_file(routes)
    write_json(checkpoint, state)
    out = tmp_path / "export"
    result = export_new_edges(candidate_dir, routes, edges, checkpoint, out,
                              expected_candidates=1, expected_evidence=2)
    assert result["peer_ip_recovery"]["multi_ip_observation_ids"] == 1
    assert sorted(row["peer_ip"] for row in pq.read_table(out / "dfoh_new_edge_evidence.parquet").to_pylist()) == [
        "192.0.2.1", "192.0.2.99"]


def test_30m_recurrence_export(config, tmp_path):
    candidate_dir, routes, edges, checkpoint = prepare(config, tmp_path)
    out = tmp_path / "recurrence-export"
    export_new_edges(candidate_dir, routes, edges, checkpoint, out,
                     expected_candidates=None, expected_evidence=None, recurrence_30m=True)
    row = pq.read_table(out / "dfoh_new_edges.parquet").to_pylist()[0]
    assert row["unique_source_file_count"] == row["distinct_five_minute_intervals"] == 1
    assert row["recurrence_status"] == "one_interval"
    assert row["distinct_interval_count"] == 1
    evidence = pq.read_table(out / "dfoh_new_edge_evidence.parquet").to_pylist()
    assert all(r["five_minute_interval"].minute == 0 and r["five_minute_interval"].second == 0 for r in evidence)
    assert row["classification_status"] == "not_evaluated"


@pytest.mark.parametrize("private", [False, True])
def test_export_cli_uses_run_filters_without_fixed_counts(config, tmp_path, private):
    config.filters.drop_private_asns = not private
    candidate_dir, routes, edges, checkpoint = prepare(config, tmp_path, private=private)
    config_path = tmp_path / "config.yaml"
    config_path.write_text(yaml.safe_dump(config.model_dump(mode="json")), encoding="utf-8")
    out = tmp_path / "export-cli"
    args = ["export-dfoh", "--candidate-directory", str(candidate_dir),
            "--update-routes", str(routes), "--update-edges", str(edges),
            "--checkpoint", str(checkpoint), "--output-directory", str(out),
            "--config", str(config_path)]
    result = CliRunner().invoke(app, args)
    assert result.exit_code == 0, result.output
    manifest = read_json(out / "dfoh_export_manifest.json")
    assert manifest["outputs"]["dfoh_new_edges"]["rows"] == 1
    assert manifest["outputs"]["dfoh_new_edge_evidence"]["rows"] == 2
    assert manifest["normalization_filters"] == config.filters.model_dump(mode="json")
    evidence = pq.read_table(out / "dfoh_new_edge_evidence.parquet").to_pylist()
    assert evidence[0]["as_path"] == [2, 3, 64512 if private else 4]
    before = {p: p.read_bytes() for p in out.iterdir()}
    repeated = CliRunner().invoke(app, args)
    assert repeated.exit_code == 1 and "refusing overwrite" in repeated.output
    assert all(p.read_bytes() == value for p, value in before.items())


def test_export_api_defaults_accept_actual_counts(config, tmp_path):
    candidate_dir, routes, edges, checkpoint = prepare(config, tmp_path)
    result = export_new_edges(candidate_dir, routes, edges, checkpoint, tmp_path / "export")
    assert result["retained_evidence_rows"] == 2


@pytest.mark.parametrize("counts", [{"expected_candidates": 66}, {"expected_evidence": 720}])
def test_export_explicit_count_assertions_still_checked(config, tmp_path, counts):
    candidate_dir, routes, edges, checkpoint = prepare(config, tmp_path)
    out = tmp_path / "export"
    with pytest.raises(PipelineError, match="row counts"):
        export_new_edges(candidate_dir, routes, edges, checkpoint, out, **counts)
    assert not out.exists()


def test_private_export_requires_matching_policy(config, tmp_path):
    config.filters.drop_private_asns = False
    candidate_dir, routes, edges, checkpoint = prepare(config, tmp_path, private=True)
    out = tmp_path / "export"
    with pytest.raises(PipelineError, match="normalized ASN policy"):
        export_new_edges(candidate_dir, routes, edges, checkpoint, out)
    assert not out.exists()
    result = export_new_edges(candidate_dir, routes, edges, checkpoint, out, filters=config.filters)
    assert result["normalization_filters"]["drop_private_asns"] is False
