"""Synthetic CAIDA/RIB union with detailed update-only evidence."""

import json
from datetime import date

import pyarrow.parquet as pq
import pytest
from typer.testing import CliRunner

from dfoh.cli import app
from dfoh.exceptions import PipelineError
from dfoh.ingestion.caida import parse_caida
from dfoh.ingestion.manifest import sha256_file, write_json
from dfoh.ingestion.mrt_parser import MRTParser
from dfoh.ingestion.rib_compact import EDGE
from dfoh.preprocessing.candidates import detect_candidates
from dfoh.preprocessing.edges import build_edges
from dfoh.preprocessing.routes import preprocess_routes
from dfoh.preprocessing.schemas import CANDIDATE_PATHS, CANDIDATES, write_rows


def inputs(config, tmp_path, partitioned):
    caida = tmp_path / "caida.txt"
    caida.write_text("1|2|-1\n8|9|0\n")
    baseline = tmp_path / "baseline.parquet"
    parse_caida(caida, date(2024, 4, 1), tmp_path / "relations.parquet", baseline, 2)
    rib = tmp_path / "compact" / "edges.parquet"
    write_rows(rib, [dict(asn_low=a, asn_high=b, observation_count=7,
                         seen_low_to_high=True, seen_high_to_low=False,
                         unique_peer_count=2, origin_adjacent_count=4)
                     for a, b in [(1, 2), (2, 3)]], EDGE, 2)
    manifest = rib.parent / "dataset_manifest.json"
    publication = dict(status="COMPLETE", source_sha256="a" * 64,
                       config_schema_fingerprint="b" * 64,
                       outputs={"edges": dict(path=rib.name, rows=2,
                                              size_bytes=rib.stat().st_size, sha256=sha256_file(rib))})
    write_json(manifest, publication)
    write_json(rib.parent / "_compact.json", publication)
    source = tmp_path / "updates.20240415.0000.gz"
    source.write_text("".join(json.dumps(dict(event_time="2024-04-15T00:00:01Z",
        message_type="announcement", prefix="192.0.2.0/24", as_path_raw=path,
        peer_asn=1, peer_ip="192.0.2.1")) + "\n" for path in ["1 2 3", "2 3 4"]))
    rows = [r.model_dump() | {"source_sha256": sha256_file(source)}
            for r in MRTParser(config.parser).records(source, "rrc00", "update")]
    routes = tmp_path / ("routes" if partitioned else "routes.parquet")
    observed = tmp_path / ("edges" if partitioned else "observed.parquet")
    preprocess_routes(rows, routes, tmp_path / "reject.parquet", config)
    build_edges(routes, observed, 2)
    return baseline, rib, manifest, routes, observed


@pytest.mark.parametrize("partitioned", [False, True])
def test_union_and_update_evidence(config, tmp_path, partitioned):
    baseline, rib, manifest, routes, observed = inputs(config, tmp_path, partitioned)
    before = rib.read_bytes(), manifest.read_bytes()
    out = tmp_path / "result"
    result = detect_candidates(baseline, observed, routes, out / "candidates.parquet",
                               out / "evidence.parquet", config, rib_edges=rib,
                               rib_manifest=manifest, topology=out / "known.parquet")
    candidates = pq.read_table(out / "candidates.parquet").to_pylist()
    assert [(r["asn_low"], r["asn_high"]) for r in candidates] == [(3, 4)]
    evidence = pq.read_table(out / "evidence.parquet").to_pylist()
    assert len(evidence) == result["candidate_path_count"] == 1
    assert evidence[0]["as_path"] == [2, 3, 4]
    assert evidence[0]["source_file"] == "updates.20240415.0000.gz"
    assert pq.ParquetFile(out / "candidates.parquet").schema_arrow.equals(CANDIDATES, check_metadata=False)
    assert pq.ParquetFile(out / "evidence.parquet").schema_arrow.equals(CANDIDATE_PATHS, check_metadata=False)
    known = {(r["asn_low"], r["asn_high"]): r for r in pq.read_table(out / "known.parquet").to_pylist()}
    assert set(known) == {(1, 2), (2, 3), (8, 9)}
    assert known[1, 2]["known_in_caida"] and known[1, 2]["known_in_rib"]
    assert not known[2, 3]["known_in_caida"] and known[2, 3]["known_in_rib"]
    assert known[8, 9]["known_in_caida"] and not known[8, 9]["known_in_rib"]
    assert known[2, 3]["rib_observation_count"] == 7
    assert known[8, 9]["rib_observation_count"] == 0
    assert (rib.read_bytes(), manifest.read_bytes()) == before
    assert (out / "known.manifest.json").exists()


@pytest.mark.parametrize("damage", ["checksum", "incomplete", "mixed_rib", "duplicate"])
def test_invalid_inputs_fail_before_outputs(config, tmp_path, damage):
    baseline, rib, manifest, routes, observed = inputs(config, tmp_path, False)
    if damage == "checksum":
        rib.write_bytes(b"corrupt")
    elif damage == "incomplete":
        value = json.loads(manifest.read_text())
        value["status"] = "RUNNING"
        write_json(manifest, value)
    elif damage == "mixed_rib":
        table = pq.read_table(routes)
        rows = table.to_pylist()
        rows[0]["source_file"] = "bview.20240415.0000.gz"
        write_rows(routes, rows, table.schema, 2)
    else:
        rows = pq.read_table(rib).to_pylist()
        write_rows(rib, rows + rows[:1], EDGE, 2)
        value = json.loads(manifest.read_text())
        value["outputs"]["edges"].update(rows=3, sha256=sha256_file(rib), size_bytes=rib.stat().st_size)
        write_json(manifest, value)
        write_json(rib.parent / "_compact.json", value)
    out = tmp_path / "result"
    with pytest.raises(PipelineError):
        detect_candidates(baseline, observed, routes, out / "candidates.parquet",
                          out / "evidence.parquet", config, rib_edges=rib,
                          rib_manifest=manifest, topology=out / "known.parquet")
    assert not list(out.glob("*.parquet"))


def test_integrated_cli_help():
    result = CliRunner().invoke(app, ["detect", "candidates-with-rib", "--help"])
    assert result.exit_code == 0
    assert "--rib-manifest" in result.output