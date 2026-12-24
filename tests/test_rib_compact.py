"""Compact mode uses synthetic RIB elements; no production source in pytest."""

import json
from collections import Counter

import pyarrow.parquet as pq
import pytest

from dfoh.ingestion.manifest import read_json
from dfoh.ingestion.rib_compact import rib_compact
from dfoh.preprocessing.edges import build_edges
from dfoh.preprocessing.routes import preprocess_routes
from dfoh.preprocessing.schemas import iter_rows


def test_compact_equality_and_resume(config, tmp_path, monkeypatch):
    config.rib_compact.cleanup_parts_after_success = False
    source = tmp_path / "bview.jsonl"
    records = [dict(event_time="2024-04-15T00:00:00Z", message_type="announcement",
                    prefix="192.0.2.0/24" if i % 7 else "2001:db8::/32",
                    as_path_raw=["1 2 3", "3 2 1", "1 {2,3}"][i % 3],
                    peer_asn=1 + i % 5, peer_ip="192.0.2.1", next_hop=None)
               for i in range(50000)]
    source.write_text("".join(json.dumps(row) + "\n" for row in records))
    from dfoh.ingestion import resume
    original = resume.committed

    def interrupt(path):
        if read_json(path.parent / "checkpoint.json")["last_committed_batch"] == 3:
            raise KeyboardInterrupt
        original(path)

    monkeypatch.setattr(resume, "committed", interrupt)
    with pytest.raises(KeyboardInterrupt):
        rib_compact(source, config, 50000)
    root = config.paths.interim / str(config.run.detection_date) / config.run.run_id / "rib_compact"
    ledger_path = next(root.glob("*/checkpoint.json"))
    state = read_json(ledger_path)
    assert state["status"] == "CANCELLED"
    assert state["processed_element_offset"] == 30000
    saved = {part["path"]: open(part["path"], "rb").read() for part in state["parts"]}
    assert not list(config.paths.processed.rglob("_compact.json"))
    monkeypatch.setattr(resume, "committed", original)
    report = rib_compact(source, config, 50000)
    assert read_json(ledger_path)["last_committed_batch"] == 5
    assert all(open(path, "rb").read() == data for path, data in saved.items())
    assert not list(root.rglob("*routes_clean*"))
    assert not list(root.rglob("*observed_edges*"))
    assert len(list(root.rglob("*.parquet"))) == 15
    from dfoh.ingestion.mrt_parser import MRTParser
    batch = [row.model_dump() | {"source_sha256": report["source_sha256"]}
             for row in MRTParser(config.parser).records(source, "rrc00", "rib")]
    baseline = tmp_path / "baseline"
    metrics = preprocess_routes(batch, baseline / "clean.parquet", baseline / "reject.parquet", config)
    build_edges(baseline / "clean.parquet", baseline / "edges.parquet", 10000)
    expected: dict = {}
    for row in iter_rows(baseline / "edges.parquet"):
        key = row["asn_low"], row["asn_high"]
        value = expected.setdefault(key, dict(observation_count=0, seen_low_to_high=False,
                                             seen_high_to_low=False, origin_adjacent_count=0, peers=set()))
        value["observation_count"] += 1
        value["seen_low_to_high"] |= row["left_asn"] == key[0]
        value["seen_high_to_low"] |= row["left_asn"] == key[1]
        value["origin_adjacent_count"] += row["is_origin_adjacent"]
        value["peers"].add(row["peer_asn"])
    output = config.paths.processed / str(config.run.detection_date) / config.run.run_id / "rib_compact"
    for row in iter_rows(output / "edges.parquet"):
        value = expected.pop((row.pop("asn_low"), row.pop("asn_high")))
        value["unique_peer_count"] = len(value.pop("peers"))
        assert value == row
    assert not expected
    paths = Counter(row["path_sequence_id"] for row in iter_rows(baseline / "clean.parquet"))
    assert {row["path_sequence_id"]: row["observation_count"] for row in iter_rows(output / "paths.parquet")} == paths
    assert pq.read_table(output / "rejections.parquet").num_rows == 100
    for key in ("accepted_paths", "rejected_paths", "filtered_ipv6_records", "total_mrt_records",
                "rejection_counts_by_reason"):
        assert report["metrics"][key] == metrics[key]
    assert report["metrics"]["ipv4_records"] == sum(i % 7 != 0 for i in range(50000))


def test_disk_reserve_and_changed_cap(config, tmp_path, monkeypatch):
    from types import SimpleNamespace

    from dfoh.exceptions import PipelineError
    from dfoh.ingestion.rib_compact import RESERVE, reserve_disk
    monkeypatch.setattr("dfoh.ingestion.rib_compact.shutil.disk_usage",
                        lambda path: SimpleNamespace(free=RESERVE - 1))
    with pytest.raises(PipelineError, match="8GiB"):
        reserve_disk(tmp_path)