"""Opt-in RIB aggregates; detailed/update processing and candidate SQL are untouched."""

import ipaddress
import logging
import shutil
import time
from collections import Counter
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from pathlib import Path

import duckdb
import psutil
import pyarrow as pa

from dfoh.config import Config, metadata_matches
from dfoh.exceptions import PipelineError
from dfoh.ingestion.manifest import read_json, sha256_file, write_json
from dfoh.ingestion.mrt_parser import MRTParser
from dfoh.ingestion.resume import SourceBatches
from dfoh.monitoring import ACTIVE, observe
from dfoh.preprocessing.edges import extract_path_edges
from dfoh.preprocessing.routes import preprocess_routes
from dfoh.preprocessing.schemas import REJECTED, atomic_writer, schema, validate_parquet, write_rows

BATCH_SIZE = 10000
RESERVE = 8 * 1024**3
SPILL = 4_000_000_000
EDGE_PART = schema(
    "asn_low:u32 asn_high:u32 observation_count:u64 seen_low_to_high:b seen_high_to_low:b "
    "unique_peer_count:u64 origin_adjacent_count:u64 peers:path"
)
EDGE = pa.schema(list(EDGE_PART)[:-1], metadata=EDGE_PART.metadata)
PATH = schema(
    "path_sequence_id:s as_path:path origin_asn:u32 observation_count:u64 "
    "example_prefix:s example_peer_asn?:u32"
)
SCHEMAS = {"edges": EDGE_PART, "paths": PATH, "rejections": REJECTED}
FINAL_SCHEMAS = {"edges": EDGE, "paths": PATH, "rejections": REJECTED}


def validate_final(destination: Path, report: dict) -> None:
    """Recheck every published byte before allowing destructive cleanup."""
    for name, expected in FINAL_SCHEMAS.items():
        entry = report["outputs"][name]
        path = destination / entry["path"]
        if path.resolve().parent != destination.resolve():
            raise PipelineError("Unsafe compact output path")
        if (path.stat().st_size != entry["size_bytes"] or sha256_file(path) != entry["sha256"]
                or validate_parquet(path, expected) != entry["rows"]):
            raise PipelineError(f"Invalid final compact output: {name}")


def validate_publication(destination: Path, summary: dict) -> None:
    """Completed resume must trust the durable publication, not just Parquet files."""
    report = summary["report"]
    manifest = read_json(destination / "dataset_manifest.json")
    quality = read_json(destination / "quality_report.json")
    if (summary.get("status") != "COMPLETE" or report.get("status") != "COMPLETE"
            or read_json(destination / "_compact.json") != report
            or manifest.get("status") != "COMPLETE"
            or manifest.get("outputs") != report["outputs"]
            or manifest.get("source_sha256") != report["source_sha256"]
            or manifest.get("config_schema_fingerprint") != report["config_schema_fingerprint"]
            or quality.get("status") != "COMPLETE"
            or quality.get("metrics") != report["metrics"]
            or quality.get("processed_elements") != report["processed_elements"]):
        raise PipelineError("Incomplete or inconsistent compact publication")
    validate_final(destination, report)


def cleanup_success(root: Path, destination: Path, summary: dict) -> None:
    """Only explicitly owned staging targets; failures cannot invalidate publication."""
    try:
        if summary["status"] != "COMPLETE":
            raise PipelineError("Cleanup requires completed publication")
        validate_publication(destination, summary)
        directory = root / summary["staging_directory"]
        if (directory.resolve().parent != root.resolve() or directory.is_symlink()
                or (directory.exists() and getattr(directory, "is_junction", lambda: False)())):
            raise PipelineError("Unsafe compact staging directory")
        if directory.exists():
            shutil.rmtree(directory)
        spill = destination / "spill"
        if spill.is_symlink() or (spill.exists() and getattr(spill, "is_junction", lambda: False)()):
            raise PipelineError("Unsafe compact spill directory")
        if spill.exists():
            shutil.rmtree(spill)
        for name in ("merge_profile.json", "merge_profile.json.tmp", "edges.parquet.tmp",
                     "paths.parquet.tmp", "rejections.parquet.tmp", "_compact.json.tmp",
                     "dataset_manifest.json.tmp", "quality_report.json.tmp"):
            (destination / name).unlink(missing_ok=True)
    except Exception as exc:
        message = f"Compact cleanup failed; final outputs remain valid: {type(exc).__name__}: {exc}"
        logging.getLogger(__name__).warning(message)
        # Also works for programmatic callers without an active RunMonitor.
        with suppress(Exception):
            quality = read_json(destination / "quality_report.json")
            quality.setdefault("warnings", []).append(message)
            write_json(destination / "quality_report.json", quality)


def complete_publication(root: Path, destination: Path, ledger: SourceBatches,
                         report: dict, request: dict, cleanup: bool) -> dict:
    validate_final(destination, report)
    report["status"] = "COMPLETE"
    write_json(destination / "dataset_manifest.json", {
        "status": "COMPLETE", "source_path": ledger.identity["source_path"],
        "source_sha256": report["source_sha256"],
        "config_schema_fingerprint": report["config_schema_fingerprint"],
        "outputs": report["outputs"],
    })
    write_json(destination / "quality_report.json", {
        "status": "COMPLETE", "metrics": report["metrics"], "warnings": [],
        "processed_elements": report["processed_elements"],
    })
    # The publication marker is last: a failed manifest/report write is not success.
    write_json(destination / "_compact.json", report)
    summary = {"status": "COMPLETE", "identity": ledger.identity, "request": request,
               "staging_directory": ledger.directory.name, "report": report,
               "final_directory": str(destination.resolve()),
               "schemas": {name: expected.serialize().to_pybytes().hex()
                           for name, expected in SCHEMAS.items()}}
    # A crash after this point can safely retry cleanup without the batch ledger.
    validate_publication(destination, summary)
    write_json(root / "completed.json", summary)
    outputs = report.get("outputs", {})
    observe(
        "completed",
        status="COMPLETE",
        output_bytes=sum(output.get("size_bytes", 0) for output in outputs.values()),
        staging_bytes=report.get("staging_bytes"),
        compact_edge_count=outputs.get("edges", {}).get("rows"),
        compact_path_count=outputs.get("paths", {}).get("rows"),
        duckdb_spill_bytes=report.get("peak_merge_spill_bytes"),
        ipv4_records=report.get("metrics", {}).get("ipv4_records"),
        filtered_ipv6_records=report.get("metrics", {}).get("filtered_ipv6_records"),
        accepted=report.get("metrics", {}).get("accepted_paths"),
        rejected=report.get("metrics", {}).get("rejected_paths"),
        rejection_counts_by_reason=report.get("metrics", {}).get("rejection_counts_by_reason"),
    )
    if cleanup:
        cleanup_success(root, destination, summary)
    return report


def reserve_disk(directory: Path, spill: bool = False) -> None:
    if shutil.disk_usage(directory).free < RESERVE + (SPILL if spill else 0):
        raise PipelineError("RIB compact requires an 8GiB free-disk reserve (plus merge spill budget)")


class CompactBatch:
    """Consume existing normalization output in memory; never store route/edge occurrences."""

    def __init__(self, config: Config, previous: dict):
        self.config = config
        self.edges: dict[tuple[int, int], dict] = {}
        self.paths: dict[str, dict] = {}
        self.rejections: list[dict] = []
        self.example_counts: Counter = Counter(previous.get("rejection_counts_by_reason", {}))

    def accept(self, table: pa.Table) -> None:
        for route in table.to_pylist():
            if route["message_type"] != "announcement" or not route["as_path"]:
                continue
            key = route["path_sequence_id"]
            path = self.paths.setdefault(key, dict(
                path_sequence_id=key, as_path=route["as_path"], origin_asn=route["origin_asn"],
                observation_count=0, example_prefix=route["prefix"], example_peer_asn=route["peer_asn"],
            ))
            path["observation_count"] += 1
            for edge in extract_path_edges(route):
                pair = (edge["asn_low"], edge["asn_high"])
                entry = self.edges.setdefault(pair, dict(
                    asn_low=pair[0], asn_high=pair[1], observation_count=0,
                    seen_low_to_high=False, seen_high_to_low=False, origin_adjacent_count=0,
                    peers=set(),
                ))
                entry["observation_count"] += 1
                entry["seen_low_to_high"] |= edge["left_asn"] == pair[0]
                entry["seen_high_to_low"] |= edge["left_asn"] == pair[1]
                entry["origin_adjacent_count"] += edge["is_origin_adjacent"]
                if edge["peer_asn"] is not None:
                    entry["peers"].add(edge["peer_asn"])

    def reject(self, table: pa.Table) -> None:
        for row in table.to_pylist():
            reason = row["drop_reason"]
            if self.example_counts[reason] < 100:
                self.rejections.append(row)
            self.example_counts[reason] += 1

    @contextmanager
    def writer(self, path: Path, expected: pa.Schema, batch_rows: int) -> Iterator[object]:
        consume = self.reject if expected.equals(REJECTED) else self.accept

        class Sink:
            def write_table(self, table: pa.Table, row_group_size: int | None = None) -> None:
                consume(table)

        yield Sink()

    def transform(self, batch: list[dict], outputs: dict[str, Path], state: dict) -> dict:
        reserve_disk(next(iter(outputs.values())).parent)
        metrics = preprocess_routes(batch, Path("clean"), Path("rejected"), self.config,
                                    writer_factory=self.writer)
        ipv4 = 0
        for record in batch:
            try:
                ipv4 += ipaddress.ip_network(record["prefix"], strict=False).version == 4
            except ValueError:
                pass
        metrics["ipv4_records"] = ipv4
        for entry in self.edges.values():
            entry["peers"] = sorted(entry["peers"])
            entry["unique_peer_count"] = len(entry["peers"])
        rows = {"edges": self.edges.values(), "paths": self.paths.values(), "rejections": self.rejections}
        for name, values in rows.items():
            write_rows(outputs[name], values, SCHEMAS[name], BATCH_SIZE)
        return metrics


def merge(ledger: SourceBatches, destination: Path) -> dict:
    """Bounded external aggregation; publication marker appears only after all outputs validate."""
    destination.mkdir(parents=True, exist_ok=True)
    reserve_disk(destination, spill=True)
    publication = destination / "_compact.json"
    publication.unlink(missing_ok=True)
    spill = destination / "spill"
    spill.mkdir(exist_ok=True)
    results = {}
    peak_spill = 0
    with duckdb.connect(config={"memory_limit": "512MB", "threads": "1",
                               "max_temp_directory_size": "4GB",
                               "temp_directory": str(spill.resolve())}) as connection:
        connection.execute("SET preserve_insertion_order=false")
        connection.execute("PRAGMA enable_profiling='json'")
        profile = destination / "merge_profile.json"
        connection.execute("SET profiling_output=?", [str(profile.resolve())])
        for name in SCHEMAS:
            parts = ledger.state.get("parts")
            if not isinstance(parts, list):
                raise PipelineError("Invalid compact batch parts")
            files = [str(part["path"]) for part in parts if part["output"] == name]
            if files:
                connection.read_parquet(files).create_view(name)
            else:
                connection.register(name, pa.Table.from_pylist([], schema=SCHEMAS[name]))
        queries = {
            "edges": """
                WITH counts AS (
                    SELECT asn_low, asn_high, sum(observation_count)::UBIGINT observation_count,
                           bool_or(seen_low_to_high) seen_low_to_high,
                           bool_or(seen_high_to_low) seen_high_to_low,
                           sum(origin_adjacent_count)::UBIGINT origin_adjacent_count
                    FROM edges GROUP BY asn_low, asn_high
                ), peers AS (
                    SELECT asn_low, asn_high, count(DISTINCT peer)::UBIGINT unique_peer_count
                    FROM (SELECT asn_low, asn_high, unnest(peers) peer FROM edges)
                    GROUP BY asn_low, asn_high
                ) SELECT c.asn_low, c.asn_high, observation_count, seen_low_to_high,
                         seen_high_to_low, coalesce(unique_peer_count, 0)::UBIGINT unique_peer_count,
                         origin_adjacent_count FROM counts c LEFT JOIN peers p
                         USING (asn_low, asn_high) ORDER BY asn_low, asn_high
            """,
            "paths": """
                SELECT path_sequence_id, first(as_path) as_path, first(origin_asn) origin_asn,
                       sum(observation_count)::UBIGINT observation_count,
                       first(example_prefix ORDER BY example_prefix, example_peer_asn) example_prefix,
                       first(example_peer_asn ORDER BY example_prefix, example_peer_asn) example_peer_asn
                FROM paths GROUP BY path_sequence_id ORDER BY path_sequence_id
            """,
            "rejections": """
                SELECT * FROM rejections QUALIFY row_number() OVER (
                    PARTITION BY drop_reason ORDER BY prefix, peer_asn, as_path_raw) <= 100
                ORDER BY drop_reason, prefix, peer_asn, as_path_raw
            """,
        }
        for name, sql in queries.items():
            reserve_disk(destination, spill=True)
            path = destination / f"{name}.parquet"
            expected = FINAL_SCHEMAS[name]
            with atomic_writer(path, expected, BATCH_SIZE) as writer:
                reader = connection.sql(sql).to_arrow_reader(BATCH_SIZE)
                assert reader is not None
                for batch in reader:
                    reserve_disk(destination)
                    writer.write_table(pa.Table.from_batches([batch]).cast(expected), row_group_size=BATCH_SIZE)
                if profile.exists():
                    peak_spill = max(peak_spill, read_json(profile).get("system_peak_temp_dir_size", 0))
            results[name] = {"path": path.name, "rows": validate_parquet(path, expected),
                             "size_bytes": path.stat().st_size, "sha256": sha256_file(path)}
    report = {"source_sha256": ledger.identity["source_sha256"],
              "config_schema_fingerprint": ledger.identity["config_schema_fingerprint"],
              "processed_elements": ledger.state["processed_element_offset"],
              "metrics": ledger.state["metrics"], "outputs": results,
              "peak_merge_spill_bytes": peak_spill}
    return report


def rib_compact(source: Path, config: Config, max_elements: int = 1000000) -> dict:
    """Separate RIB-only mode; max_elements=0 explicitly opts into a full source."""
    started = time.monotonic()
    if max_elements < 0:
        raise ValueError("max_elements must be nonnegative")
    data = config.model_dump(mode="json")
    data["parser"]["batch_rows"] = BATCH_SIZE
    effective = Config.model_validate(data)
    root = effective.paths.interim / str(effective.run.detection_date) / effective.run.run_id / "rib_compact"
    root.mkdir(parents=True, exist_ok=True)
    destination = effective.paths.processed / str(effective.run.detection_date) / effective.run.run_id / "rib_compact"
    request = {"source": str(source.resolve()), "config": config.model_dump(mode="json"),
               "max_elements": max_elements}
    completed = read_json(root / "completed.json")
    if completed:
        if (not metadata_matches(completed["request"], request)
                or completed["identity"]["source_sha256"] != sha256_file(source)
                or completed["schemas"] != {name: expected.serialize().to_pybytes().hex()
                                             for name, expected in SCHEMAS.items()}):
            raise PipelineError("Completed compact source/config fingerprint changed")
        validate_publication(destination, completed)
        report = completed["report"]
        outputs = report.get("outputs", {})
        observe(
            "completed",
            status="COMPLETE",
            output_bytes=sum(output.get("size_bytes", 0) for output in outputs.values()),
            staging_bytes=report.get("staging_bytes"),
            compact_edge_count=outputs.get("edges", {}).get("rows"),
            compact_path_count=outputs.get("paths", {}).get("rows"),
            duckdb_spill_bytes=report.get("peak_merge_spill_bytes"),
            ipv4_records=report.get("metrics", {}).get("ipv4_records"),
            filtered_ipv6_records=report.get("metrics", {}).get("filtered_ipv6_records"),
            accepted=report.get("metrics", {}).get("accepted_paths"),
            rejected=report.get("metrics", {}).get("rejected_paths"),
            rejection_counts_by_reason=report.get("metrics", {}).get("rejection_counts_by_reason"),
        )
        if config.rib_compact.cleanup_parts_after_success:
            cleanup_success(root, destination, completed)
        return completed["report"]
    parser = MRTParser(effective.parser)
    reserve_disk(root)
    observe("stage_transition", stage="rib_compact", source_file=source.name,
            total_elements=max_elements or None)

    def transform(batch: list[dict], outputs: dict[str, Path], state: dict) -> dict:
        token = ACTIVE.set(None)
        try:
            metrics = CompactBatch(effective, state["metrics"]).transform(batch, outputs, state)
        finally:
            ACTIVE.reset(token)
        observe(source_file=source.name,
                processed_elements=state["processed_element_offset"] + len(batch),
                accepted=state["metrics"].get("accepted_paths", 0) + metrics.get("accepted_paths", 0),
                rejected=state["metrics"].get("rejected_paths", 0) + metrics.get("rejected_paths", 0),
                ipv4_records=state["metrics"].get("ipv4_records", 0)
                + metrics.get("ipv4_records", 0),
                filtered_ipv6_records=state["metrics"].get("filtered_ipv6_records", 0)
                + metrics.get("filtered_ipv6_records", 0),
                rejection_counts_by_reason=dict(
                    Counter(state["metrics"].get("rejection_counts_by_reason", {}))
                    + Counter(metrics.get("rejection_counts_by_reason", {}))
                ))
        return metrics

    ledger = SourceBatches(root, source, "rib", effective, parser.backend, schemas=SCHEMAS,
                           transform=transform, max_elements=max_elements,
                           identity_extra={"mode": "rib_compact_v1", "max_elements": max_elements,
                                           "original_config": config.model_dump(mode="json")})
    previous = read_json(root / "request.json")
    if previous and not metadata_matches(previous, request):
        raise PipelineError("RIB compact resume request changed")
    if not previous:
        write_json(root / "request.json", request)
    ledger.run(parser)
    observe("stage_transition", stage="rib_compact_merge")
    report = merge(ledger, destination)
    report["elapsed_seconds"] = time.monotonic() - started
    # Telemetry must not turn a validated merge into a processing failure.
    with suppress(Exception):
        memory = psutil.Process().memory_info()
        report["peak_rss_bytes"] = getattr(memory, "peak_wset", memory.rss)
    parts = ledger.state.get("parts")
    if not isinstance(parts, list):
        raise PipelineError("Invalid compact batch parts")
    report["staging_bytes"] = sum(part["size_bytes"] for part in parts)
    return complete_publication(root, destination, ledger, report, request,
                                config.rib_compact.cleanup_parts_after_success)