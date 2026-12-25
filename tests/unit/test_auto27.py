"""Offline tests for the time-window launcher and the data it feeds into export_ml_full."""

import bz2
import csv
import gzip
import json
import random
import struct
from datetime import timedelta
from functools import partial
from pathlib import Path
from types import SimpleNamespace

import pytest

pytest.importorskip("numba")
pytest.importorskip("pybgpkit_parser")

from dfoh.auto27 import __main__ as cli
from dfoh.auto27 import observations, sources
from dfoh.auto27.deltas import deltas
from dfoh.auto27.rib import extract, sequence
from dfoh.auto27.training import witnesses
from dfoh.exports.ml_topological import validate_ml_csv
from dfoh.exports.path_evidence import group_paths
from dfoh.features.topological import FeatureComputer, TopologyGraph

START = cli.timestamp("2024-04-15T00:00Z")
STEP = timedelta(minutes=5)


def test_time_boundaries():
    assert cli.timestamp("2024-04-15T03:30+03:30") == START == cli.timestamp("2024-04-15")
    with pytest.raises(ValueError):
        cli.timestamp("2024-04-15T00:01")
    with pytest.raises(ValueError):
        list(cli.windows(START, START))
    assert list(cli.windows(START - STEP, START + STEP)) == [
        (START - STEP, START),
        (START, START + STEP),
    ]


def test_sources_at_month_boundary():
    class Fake:
        def prior(self, kind, start):
            return kind

        def get(self, url):
            return url

    t = cli.timestamp("2024-05-01T00:05")
    files = sources.gather(Fake(), t, t + STEP)
    assert files["previous"].endswith("2024.04/bview.20240430.1600.gz")
    assert files["rib"].endswith("2024.05/bview.20240501.0000.gz")
    assert sorted(k for k in files if k.startswith("updates")) == [
        "updates.20240501.0000.gz",
        "updates.20240501.0005.gz",
    ]


def test_pdb_uses_generation_time_and_detects_modified_cache(tmp_path):
    c = sources.Cache(tmp_path)
    for day, stamp in [(14, START), (13, START - STEP)]:
        path = tmp_path / f"peeringdb_2_dump_2024_04_{day}.json"
        path.write_text(
            json.dumps(
                {
                    key: dict(meta=dict(generated=stamp.timestamp()), data=[1])
                    for key in ("net", "org", "netfac", "netixlan")
                }
            )
        )
    assert c.prior("pdb", START) == path
    path.write_text("{}")
    with pytest.raises(ValueError, match="changed"):
        c.prior("pdb", START)


def test_rib_path_normalization_cache_and_timestamp(tmp_path):
    attr = struct.pack("!BBIII", 2, 3, 1, 1, 2)
    assert sequence(attr) == (1, 2)
    assert not sequence(struct.pack("!BBIII", 2, 3, 1, 2, 1))
    assert not sequence(struct.pack("!BBII", 1, 2, 1, 2))
    entry = struct.pack("!IBHHIHBBB", 1, 0, 1, 1, 1, 3 + len(attr), 64, 2, len(attr)) + attr
    source = tmp_path / "bview.20240415.0000.gz"

    def data(t):
        return gzip.compress(struct.pack("!IHHI", int(t.timestamp()), 13, 2, len(entry)) + entry)

    source.write_bytes(data(START - STEP))
    with pytest.raises(ValueError, match="timestamp"):
        extract(source, tmp_path)
    source.write_bytes(data(START))
    result = extract(source, tmp_path)
    assert result.read_text() == "1 2\n"
    result.write_text("changed")
    with pytest.raises(ValueError, match="validation"):
        extract(source, tmp_path)


def test_batched_topology_matches_reference():
    edges = [(1, 2), (1, 3), (2, 3), (3, 4), (4, 5), (6, 7)]
    graph = TopologyGraph(edges)
    pairs = [(1, 4), (1, 5), (2, 4), (4, 6), (4, 8)]
    exact = FeatureComputer(graph)
    actual = deltas(graph, set(range(1, 8)), pairs)
    for key, values in zip(pairs, actual, strict=True):
        assert tuple(values) == pytest.approx(exact.compute(*key).values, abs=1e-10)


def test_pre_window_links_excluded_and_counts_reconcile(tmp_path, monkeypatch):
    cfg = cli.configuration(
        START + STEP,
        START + 2 * STEP,
        dict(rib=Path("bview.20240415.0000.gz"), relations=Path("20240401.as-rel.txt.bz2")),
    )

    def event(t, path):
        return SimpleNamespace(
            timestamp=t.timestamp(), elem_type="A", as_path=path, peer_asn=1, prefix="192.0.2.0/24"
        )

    files = {f"updates.20240415.00{s}.gz": tmp_path / s for s in ["00", "05"]}
    records = {
        "00": [event(START, "1 2")],
        "05": [
            event(START + STEP, "1 2 2 3"),
            event(START + STEP, "1 2 3"),
            event(START + 2 * STEP, "1 9"),
        ],
    }
    monkeypatch.setattr(observations, "Parser", lambda f: records[Path(f).name])
    edges = {(1, 3)}
    candidates = observations.observe(files, edges, cfg)
    assert edges == {(1, 2), (1, 3)} and set(candidates) == {(2, 3)}
    observations.handoff(tmp_path, edges, candidates, cfg)
    assert validate_ml_csv(tmp_path / "links.csv", cfg) == 1
    with (tmp_path / "links.csv").open() as f:
        links = {(2, 3): next(csv.DictReader(f))}
    grouped, _ = group_paths(tmp_path / "paths.csv", links, cfg)
    assert grouped[2, 3][1, 2, 3].count == 2


def test_training_only_uses_supported_paths(tmp_path):
    path = tmp_path / "previous.txt"
    path.write_text("1 2 3 4\n1 2 3 5\n")
    links, base, seen = witnesses(path, {(1, 2), (2, 3), (3, 4)}, random.Random(1))
    assert links == {(3, 4): (1, 2, 3, 4)}
    assert (3, 5) in seen and 5 not in base


def test_unreadable_updates_do_not_produce_an_empty_success(tmp_path, monkeypatch):
    cfg = cli.configuration(
        START,
        START + STEP,
        dict(rib=Path("bview.20240415.0000.gz"), relations=Path("20240401.as-rel.txt.bz2")),
    )
    monkeypatch.setattr(observations, "Parser", lambda f: [])
    with pytest.raises(ValueError, match="No BGP records"):
        observations.observe({"updates.20240415.0000.gz": tmp_path / "file"}, set(), cfg)


def test_first_of_month_and_quarter_look_back(tmp_path, monkeypatch):
    c = sources.Cache(tmp_path)
    monkeypatch.setattr(c, "get", lambda url, *args: args[0] if args else url)
    t = cli.timestamp("2024-01-01")
    assert c.prior("relations", t).endswith("/20231201.as-rel.txt.bz2")
    assert c.prior("cones", t) == "asrank-20231201.csv"
    assert c.prior("org", t).endswith("/20231001.as-org2info.jsonl.gz")
    assert c.prior("radb", t).endswith("/2023/radb.db.20231231.gz")


def test_one_header_across_days_atomic_publication_and_reuse(tmp_path, monkeypatch):
    def fake(root, work, a, b):
        folder = work / "export"
        cli.write_headers(folder)
        with (folder / "X_27.csv").open("a") as f:
            f.write(",".join(["0"] * 27) + "\n")
        return {"counts": {"paths": 1}}

    monkeypatch.setattr(cli, "daily", fake)
    folder = cli.run(tmp_path, START - STEP, START + STEP)
    x = folder / "X_27.csv"
    assert [len(row.split(",")) for row in x.read_text().splitlines()] == [27, 27, 27]
    assert cli.run(tmp_path, START - STEP, START + STEP) == folder
    x.write_text("bad")
    with pytest.raises(ValueError, match="changed"):
        cli.run(tmp_path, START - STEP, START + STEP)


def test_missing_archive_leaves_no_results(tmp_path, monkeypatch):
    def fail(*args):
        raise sources.Unavailable("missing RIB")

    monkeypatch.setattr(cli, "gather", fail)
    with pytest.raises(sources.Unavailable):
        cli.run(tmp_path, START, START + STEP)
    assert not list(tmp_path.rglob("*.csv"))


def test_archives_to_numeric_matrix(tmp_path, monkeypatch):
    """Run the real pipeline on a miniature cache with a stub UPDATE decoder."""
    raw = tmp_path / "raw"
    raw.mkdir()
    (raw / "20240401.as-rel.txt.bz2").write_bytes(bz2.compress(b"1|2|0\n"))
    (raw / "20240401.as-org2info.jsonl.gz").write_bytes(
        gzip.compress(b'{"organizationId":"a","country":"CH"}\n{"asn":2,"organizationId":"a"}\n')
    )
    (raw / "radb.db.20240414.gz").write_bytes(
        gzip.compress(b"aut-num: AS3\nexport: to AS1 announce AS3\n")
    )
    (raw / "asrank-20240401.csv").write_text(
        "asn,cone\n" + "".join(f"{n},{n}\n" for n in range(1, 81))
    )
    pdb = {
        "org": [dict(id=4, country="CH")],
        "net": [dict(org_id=4, asn=2)],
        "netfac": [dict(local_asn=2, city="Bern", country="CH", fac_id=7)],
        "netixlan": [dict(asn=2, ix_id=5)],
    }
    (raw / "peeringdb_2_dump_2024_04_14.json").write_text(
        json.dumps(
            {k: dict(data=v, meta=dict(generated=START.timestamp() - 1)) for k, v in pdb.items()}
        )
    )
    for t in (START, START - timedelta(hours=8)):
        payload = bytearray()
        for i in range(1, 78):
            attr = struct.pack("!BBIIII", 2, 4, i, i + 1, i + 2, i + 3)
            entry = struct.pack("!IBHHIHBBB", i, 0, 1, 1, 1, 3 + len(attr), 64, 2, len(attr)) + attr
            payload += struct.pack("!IHHI", int(t.timestamp()), 13, 2, len(entry)) + entry
        (raw / f"bview.{t:%Y%m%d.%H%M}.gz").write_bytes(gzip.compress(payload))
    (raw / "updates.20240415.0000.gz").write_bytes(gzip.compress(b"fixture"))
    event = SimpleNamespace(
        elem_type="A", as_path="1 3", peer_asn=1, prefix="192.0.2.0/24", timestamp=START.timestamp()
    )
    monkeypatch.setattr(observations, "Parser", lambda f: [event])
    monkeypatch.setattr(cli, "build_models", partial(cli.build_models, n=8))
    folder = cli.run(tmp_path, START, START + STEP)
    with (folder / "X_27.csv").open() as f:
        (row,) = csv.DictReader(f)
    assert len(row) == 27 and row["bidi"] == "1"
    assert all(0 <= float(row[k]) <= 1 for k in ("degree", "cone", "cone_degree"))
    manifest = json.loads((folder / "manifest.json").read_text())
    assert manifest["windows"][0]["training"]["rows"] == 16
    assert manifest["windows"][0]["counts"]["checked_paths"] == 1
