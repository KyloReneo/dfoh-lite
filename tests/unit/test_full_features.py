"""Exercise both the native handoff and the portable path aggregate."""

import csv
import gzip
import json
from collections import Counter

import pytest

from dfoh.exceptions import PipelineError
from dfoh.exports import ml_topological as ml
from dfoh.exports.full import FEATURES, export_ml_full
from dfoh.exports.path_evidence import group_paths
from dfoh.features.bidirectionality import evidence_flags, registered_directions
from dfoh.features.path_patterns import CONE, DEGREE, PathScorer, encode
from dfoh.features.peering import PEERING, cosine_distance, load_attributes
from dfoh.features.topological import FEATURE_NAMES, TopologyGraph
from dfoh.ingestion.manifest import publication_lock, read_json, sha256_file
from scripts.train_aspath_models import train
from tests.unit.test_ml_topological import published as published


def test_publication_lock_excludes_a_second_writer_then_releases(tmp_path):
    path = tmp_path / ".export.lock"
    with publication_lock(path), pytest.raises(OSError), publication_lock(path):
        pytest.fail("A concurrent writer acquired the lock")
    with publication_lock(path):
        assert path.is_file()


def test_last_six_deltas_padding_and_missing_nodes():
    graph = TopologyGraph([(1, 2), (2, 3)])
    raw = encode((1, 2, 3), graph, {1: 5, 2: 2})
    assert [raw[k] for k in DEGREE] == [0, 0, 0, 0, -1, 1]
    assert [raw[k] for k in CONE] == [0, 0, 0, 0, 3, 1]
    assert (raw["degree_missing"], raw["cone_missing"]) == (0, 1)
    long = encode(tuple(range(1, 9)), graph, {i: i * i for i in range(1, 9)})
    assert [long[k] for k in CONE] == [-5, -7, -9, -11, -13, -15]
    assert long["degree_missing"] == 5


def test_cosine_missing_disjoint_and_shared():
    assert cosine_distance(Counter(), Counter("b")) == -1
    assert cosine_distance(Counter("a"), Counter("b")) == 1
    assert cosine_distance(Counter("abc"), Counter("abc")) == 0
    assert cosine_distance(Counter("ab"), Counter("b")) == pytest.approx(1 - 2**-0.5)


def test_nested_cyclic_as_sets_and_bgp(tmp_path):
    source = tmp_path / "radb.gz"
    source.write_bytes(
        gzip.compress(
            b"as-set: AS-X\nmembers: AS-Y\n\nas-set: AS-Y\nmembers: AS-X,\n AS1\n\naut-num: AS3\nimport: from AS-X accept ANY\n"
        )
    )
    radb = registered_directions(source, {(1, 3)})
    assert radb == {(3, 1)}
    assert evidence_flags((1, 3), set(), radb)["bidi"] == 0
    assert evidence_flags((1, 3), {(1, 3)}, radb)["bidi"] == 1
    assert evidence_flags((1, 3), {(1, 3), (3, 1)}, set())["bidi"] == 1


def test_path_csv_grouping_and_rejection(config, tmp_path):
    t = config.sources.ripe_ris.updates_start.isoformat()
    candidates = {
        (1, 3): dict(
            candidate_id="c",
            first_seen=t,
            last_seen=t,
            observation_count=3,
            origin_adjacent_count=3,
        )
    }
    p = tmp_path / "paths.csv"
    header = "candidate_id,asn_low,asn_high,as_path,hop_index,first_seen_utc,last_seen_utc,path_observation_count,origin_adjacent,in_last_six\n"
    r1 = f"c,1,3,1 3,0,{t},{t},2,True,True\n"
    r2 = f"c,1,3,2 3 1,1,{t},{t},1,True,True\n"
    p.write_text(header + r1 + r2)
    grouped, flags = group_paths(p, candidates, config)
    assert flags == {(1, 3), (3, 1)} and len(grouped[1, 3]) == 2
    for bad in (r1, r1 + r1, r1 + r2.replace("2 3 1", "2 1 4"), r2.replace("c,", "x,")):
        p.write_text(header + bad)
        with pytest.raises(PipelineError):
            group_paths(p, candidates, config)


def test_native_export_with_trained_models(published, tmp_path):
    pytest.importorskip("sklearn")
    _, evidence, _, topology, out, config = published
    ml.export_ml_topological(*published)
    cutoff = config.sources.ripe_ris.updates_start
    data = tmp_path / "train.csv"
    with data.open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow([*DEGREE, *CONE, "label"])
        for i in range(20):
            writer.writerow([i - 10] * 12 + [int(i >= 10)])
    models = tmp_path / "models"
    train(data, models, cutoff)
    pdb = tmp_path / "peering.json"
    dump = {
        k: dict(meta=dict(generated=cutoff.timestamp() - 100), data=[])
        for k in ("org", "net", "netixlan", "netfac")
    }
    dump["netixlan"]["data"] = [dict(asn=2, ix_id=42)]
    dump["netfac"]["data"] = [dict(local_asn=2, fac_id=5, city="A", country="CH")]
    pdb.write_text(json.dumps(dump))
    org = tmp_path / "org.gz"
    org.write_bytes(
        gzip.compress(b'{"organizationId":"a","country":"CH"}\n{"asn":2,"organizationId":"a"}\n')
    )
    irr = tmp_path / "radb.gz"
    irr.write_bytes(gzip.compress(b"aut-num: AS3\nexport: to AS1 announce AS3\n"))
    cones = tmp_path / "cones.csv"
    cones.write_text("asn,cone\n1,3\n3,2\n")
    dest = tmp_path / "result"
    args = (out / ml.FILENAME, evidence, topology, pdb, org, irr, cones, models, dest, config)
    result = export_ml_full(*args)
    assert result == read_json(dest / "manifest.json")
    assert result["counts"]["checked_paths"] == 1
    assert len(set(FEATURES)) == 27 and FEATURES[:18] == FEATURE_NAMES
    with (dest / "ml_features_27.csv").open() as f:
        (row,) = csv.DictReader(f)
    assert row["as_path"] == "1 3" and row["path_observation_count"] == "2"
    assert row["bidi"] == "1" and row["radb_high_low"] == "1"
    assert all(float(row[name]) == 0 for name in PEERING)
    with (dest / "X_27.csv").open() as f:
        (numeric,) = csv.DictReader(f)
    assert list(numeric) == list(FEATURES) and numeric == {k: row[k] for k in FEATURES}
    assert sha256_file(dest / "X_27.csv") == result["outputs"]["X_27.csv"]
    with pytest.raises(PipelineError, match="overwrite"):
        export_ml_full(*args)
    cones.write_text("asn,cone\n1,3\n")
    unchecked = export_ml_full(*args[:-2], tmp_path / "incomplete", config)
    assert unchecked["counts"]["paths"] == 1 and unchecked["counts"]["checked_paths"] == 0
    dump["net"]["meta"]["generated"] = cutoff.timestamp()
    pdb.write_text(json.dumps(dump))
    with pytest.raises(PipelineError, match="late"):
        load_attributes(pdb, org, cutoff)
    info = read_json(models / "info.json")
    info["columns"]["degree"].reverse()
    (models / "info.json").write_text(json.dumps(info))
    with pytest.raises(PipelineError, match="schema"):
        PathScorer(models, cutoff)
