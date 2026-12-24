"""Historical graph publication must not influence candidate discovery."""

from collections import Counter

import pyarrow.parquet as pq
import pytest
import yaml
from typer.testing import CliRunner

from dfoh.cli import app
from dfoh.graph.builder import build_topology
from dfoh.graph.contracts import load_topology_edges
from dfoh.ingestion.historical_updates import historical_output_directory
from dfoh.ingestion.manifest import sha256_file
from dfoh.preprocessing.candidate_two_pass import run_two_pass
from dfoh.preprocessing.candidates import detect_candidates
from dfoh.preprocessing.schemas import CANDIDATE_PATHS, CANDIDATES, dataset_files, iter_rows
from tests.unit.test_candidate_rib_topology import inputs
from tests.unit.test_graph_builder import prepare_caida, prepare_rib
from tests.unit.test_historical_updates import prepare_history


def multiset(path):
    return Counter(repr(sorted(row.items())) for row in iter_rows(path))


@pytest.mark.parametrize("mode", ["ordinary", "rib", "two_pass"])
def test_candidate_and_evidence_preserved(config, tmp_path, monkeypatch, mode):
    (tmp_path / "detection").mkdir()
    _, _, _, routes, observed = inputs(config, tmp_path / "detection", False)
    baseline = prepare_caida(config)
    rib = prepare_rib(config, tmp_path / "rib-fixture")
    rib_manifest = rib.parent / "dataset_manifest.json"
    config.parser.backend = "python"

    def discover(output):
        if mode == "two_pass":
            run_two_pass(baseline, rib, rib_manifest, observed, routes, output, config)
            return output / "new_link_candidates.parquet", output / "candidate_paths"
        kwargs = (
            dict(rib_edges=rib, rib_manifest=rib_manifest, topology=output / "known_topology.parquet")
            if mode == "rib" else {}
        )
        candidates, evidence = output / "new_link_candidates.parquet", output / "candidate_paths.parquet"
        detect_candidates(baseline, observed, routes, candidates, evidence, config, **kwargs)
        return candidates, evidence

    before_paths = discover(tmp_path / "before")
    before_rows = [multiset(path) for path in before_paths]
    before_hashes = {p: sha256_file(p) for p in tmp_path.rglob("*") if p.is_file()}
    prepare_history(config, monkeypatch)
    history = historical_output_directory(config) / "historical_observed_edges.parquet"
    graph = tmp_path / "topology_edges.parquet"
    build_topology(baseline, history, graph, config, rib_edges=rib)
    assert (3, 4) in [(r["asn_low"], r["asn_high"]) for r in load_topology_edges(graph).to_pylist()]
    assert all(sha256_file(p) == digest for p, digest in before_hashes.items())
    after_paths = discover(tmp_path / "after")
    assert [multiset(path) for path in after_paths] == before_rows
    for before, after in zip(before_paths, after_paths, strict=True):
        assert [pq.ParquetFile(p).schema_arrow.serialize().to_pybytes() for p in dataset_files(before)] == [
            pq.ParquetFile(p).schema_arrow.serialize().to_pybytes() for p in dataset_files(after)
        ]
    for paths in (before_paths, after_paths):
        for path, expected in zip(paths, (CANDIDATES, CANDIDATE_PATHS), strict=True):
            for part in dataset_files(path):
                actual = pq.ParquetFile(part).schema_arrow
                assert actual.equals(expected, check_metadata=False)
                assert actual.metadata == expected.metadata
        assert any(row["asn_low"] == 3 and row["asn_high"] == 4 for row in iter_rows(paths[0]))
        assert all(row["event_time"] >= config.sources.ripe_ris.updates_start for row in iter_rows(paths[1]))


@pytest.mark.parametrize("command", ["build-historical-updates", "build-topology"])
def test_cli_help(command):
    result = CliRunner().invoke(app, [command, "--help"])
    assert result.exit_code == 0, result.output
    assert "--config" in result.output


def test_topology_cli_workspace(config, tmp_path, monkeypatch):
    config.sources.ripe_ris.historical_update_days = 0
    prepare_caida(config)
    cfg = tmp_path / "configuration.yaml"
    cfg.write_text(yaml.safe_dump(config.model_dump(mode="json")), encoding="utf-8")
    outside = tmp_path / "outside"
    outside.mkdir()
    monkeypatch.chdir(outside)
    result = CliRunner().invoke(app, [
        "--root", str(tmp_path), "build-topology", "--config", cfg.name,
    ])
    assert result.exit_code == 0, result.output
    target = config.paths.processed / str(config.run.detection_date) / config.run.run_id / "topology_edges.parquet"
    assert load_topology_edges(target).num_rows == 2
