"""Explicit bounded local validation, never collected by pytest; no full RIB run."""

import json
import time
from collections import Counter
from contextlib import contextmanager
from pathlib import Path

from dfoh.config import load_config
from dfoh.ingestion import resume
from dfoh.ingestion.manifest import read_json, write_json
from dfoh.ingestion.rib_compact import CompactBatch, rib_compact
from dfoh.monitoring import RunMonitor
from dfoh.preprocessing.edges import extract_path_edges
from dfoh.preprocessing.routes import preprocess_routes
from dfoh.preprocessing.schemas import REJECTED, iter_rows


def main() -> None:
    config = load_config(Path("configs/smoke-30m.yaml"))
    data = config.model_dump(mode="json")
    data["run"]["run_id"] = "rrc00-2024-04-15-rib-compact-million-v1"
    config = type(config).model_validate(data)
    config.rib_compact.cleanup_parts_after_success = False
    source = config.paths.raw / "ripe-ris" / "rrc00" / "2024-04-15" / "bview.20240415.0000.gz"
    output = config.paths.processed / "2024-04-15" / config.run.run_id
    edges: dict = {}
    paths: Counter = Counter()
    metrics: Counter = Counter()
    reasons: Counter = Counter()
    transformed = []
    original_transform = CompactBatch.transform
    original_committed = resume.committed

    @contextmanager
    def writer(path, expected, batch_rows):
        class Sink:
            def write_table(self, table, row_group_size=None):
                if expected.equals(REJECTED):
                    return
                for row in table.to_pylist():
                    if row["as_path"]:
                        paths[row["path_sequence_id"]] += 1
                    for edge in extract_path_edges(row):
                        key = edge["asn_low"], edge["asn_high"]
                        value = edges.setdefault(key, [0, False, False, 0, set()])
                        value[0] += 1
                        value[1] |= edge["left_asn"] == key[0]
                        value[2] |= edge["left_asn"] == key[1]
                        value[3] += edge["is_origin_adjacent"]
                        if edge["peer_asn"] is not None:
                            value[4].add(edge["peer_asn"])
        yield Sink()

    def reference(self, batch, outputs, state):
        values = preprocess_routes(batch, Path("reference-clean"), Path("reference-rejected"),
                                   config, writer_factory=writer)
        reasons.update(values.pop("rejection_counts_by_reason", {}))
        metrics.update(values)
        transformed.append(state["last_committed_batch"] + 1)
        return original_transform(self, batch, outputs, state)

    def interrupt(path):
        original_committed(path)
        if read_json(path.parent / "checkpoint.json")["last_committed_batch"] == 3:
            raise KeyboardInterrupt

    CompactBatch.transform = reference
    resume.committed = interrupt
    started = time.monotonic()
    try:
        try:
            with RunMonitor(output, config.run.run_id):
                rib_compact(source, config, 1000000)
        except KeyboardInterrupt:
            pass
        else:
            raise AssertionError("Expected interruption after batch 3; use a fresh validation run ID")
        root = config.paths.interim / "2024-04-15" / config.run.run_id / "rib_compact"
        ledger = read_json(next(root.glob("*/checkpoint.json")))
        assert ledger["status"] == "CANCELLED"
        assert ledger["processed_element_offset"] == 30000
        assert not (output / "rib_compact" / "_compact.json").exists()
        committed_before = {part["path"]: Path(part["path"]).stat().st_mtime_ns for part in ledger["parts"]}
        resume.committed = original_committed
        with RunMonitor(output, config.run.run_id):
            report = rib_compact(source, config, 1000000)
        assert transformed == list(range(1, 101))
        assert all(Path(path).stat().st_mtime_ns == mtime for path, mtime in committed_before.items())
        assert report["processed_elements"] == 1000000
        for key, value in metrics.items():
            assert report["metrics"].get(key, 0) == value, key
        assert report["metrics"]["rejection_counts_by_reason"] == reasons
        assert report["metrics"]["ipv4_records"] == (
            1000000 - metrics["filtered_ipv6_records"] - metrics["invalid_prefix_records"])
        for row in iter_rows(output / "rib_compact" / "edges.parquet"):
            value = edges.pop((row["asn_low"], row["asn_high"]))
            assert [row["observation_count"], row["seen_low_to_high"], row["seen_high_to_low"],
                    row["origin_adjacent_count"], row["unique_peer_count"]] == value[:4] + [len(value[4])]
        assert not edges
        for row in iter_rows(output / "rib_compact" / "paths.parquet"):
            assert paths.pop(row["path_sequence_id"]) == row["observation_count"]
        assert not paths
        assert not list(root.rglob("*routes_clean*")) and not list(root.rglob("*observed_edges*"))
        report.update(validation_elapsed_seconds=time.monotonic() - started,
                      equality="exact against existing routines in-memory; prior RIB sample absent",
                      resume="batch 3 CANCELLED; batches 4-100 resumed; committed mtimes unchanged")
        write_json(output / "validation.json", report)
        print(json.dumps(report, indent=2))
    finally:
        CompactBatch.transform = original_transform
        resume.committed = original_committed


if __name__ == "__main__":
    main()