"""Dataset manifests, bounded validation, and reproducible quality summaries."""

from pathlib import Path
from typing import Any

import duckdb
import pyarrow.parquet as pq

from dfoh.config import Config
from dfoh.constants import SCHEMA_VERSION
from dfoh.exceptions import PipelineError
from dfoh.ingestion.manifest import read_json, sha256_file, utc_now, write_json
from dfoh.preprocessing.candidates import parquet_input, sql_literal
from dfoh.preprocessing.schemas import SCHEMAS, dataset_files, dataset_size, validate_parquet

PARENTS = {
    "caida_relationships": ["raw_caida"],
    "baseline_edges": ["caida_relationships"],
    "mrt_records": ["raw_ris"],
    "routes_clean": ["mrt_records"],
    "rejected_paths": ["mrt_records"],
    "observed_edges": ["routes_clean"],
    "new_link_candidates": ["baseline_edges", "observed_edges"],
    "candidate_paths": ["new_link_candidates", "observed_edges", "routes_clean"],
}


def dataset_manifest(outputs: dict[str, Path], destination: Path, config: Config) -> dict:
    """Record hashes, schema versions, lineage, row counts, and time bounds."""
    import os

    datasets = []
    for name, path in outputs.items():
        metadata = pq.ParquetFile(dataset_files(path)[0])
        minimum = maximum = None
        time_column = (
            "event_time"
            if "event_time" in metadata.schema_arrow.names
            else "first_seen"
            if "first_seen" in metadata.schema_arrow.names
            else None
        )
        if time_column:
            upper = "last_seen" if time_column == "first_seen" else time_column
            with duckdb.connect() as connection:
                bounds = connection.execute(
                    f"SELECT min({time_column}), max({upper}) FROM read_parquet({parquet_input(path)})"
                ).fetchone()
                assert bounds is not None
                minimum, maximum = bounds
        datasets.append(
            dict(
                logical_dataset_name=name,
                schema_version=SCHEMA_VERSION,
                relative_path=Path(os.path.relpath(path, destination.parent)).as_posix(),
                row_count=sum(pq.ParquetFile(part).metadata.num_rows for part in dataset_files(path)),
                byte_size=dataset_size(path),
                sha256=sha256_file(path),
                creation_timestamp=utc_now(),
                source_run_id=config.run.run_id,
                minimum_event_time=minimum,
                maximum_event_time=maximum,
                dependencies=PARENTS[name],
            )
        )
        if path.is_dir():
            datasets[-1]["parts"] = read_json(path / "_dataset.json")["parts"]
    result: dict[str, Any] = {
        "schema_version": SCHEMA_VERSION,
        "source_run_id": config.run.run_id,
        "datasets": datasets,
    }
    if not config.parser.persist_mrt_records:
        # Preserve the logical raw_ris -> mrt_records -> routes/rejections lineage
        # without claiming a nonexistent Parquet artifact.
        state = read_json(outputs["routes_clean"].parent / "stage_state.json")
        parents = {}
        for name, checkpoint in state.items():
            if name.startswith("parse_routes_") and checkpoint.get("signature", {}).get("config") == config.model_dump(mode="json"):
                parents.update(checkpoint["signature"]["parents"])
        result["intermediate_lineage"] = {
            "mrt_records": {"persisted": False, "dependencies": ["raw_ris"], "source_checksums": parents}
        }
    write_json(destination, result)
    return result


def summarize(outputs: dict[str, Path]) -> dict:
    """Compute exact distinct statistics in DuckDB, not Python day-sized sets."""
    result: dict[str, Any] = {"output_row_counts": {}, "output_file_sizes": {}}
    for name, path in outputs.items():
        result["output_row_counts"][name] = sum(pq.ParquetFile(part).metadata.num_rows for part in dataset_files(path))
        result["output_file_sizes"][name] = dataset_size(path)
    with duckdb.connect() as connection:
        routes = parquet_input(outputs["routes_clean"])
        route_stats = connection.execute(
            f"SELECT count(DISTINCT as_path), count(DISTINCT prefix), count(DISTINCT peer_asn) FROM read_parquet({routes}) WHERE message_type='announcement'"
        ).fetchone()
        edges = parquet_input(outputs["observed_edges"])
        edge_stats = connection.execute(
            f"SELECT count(*), count(DISTINCT (asn_low,asn_high)) FROM read_parquet({edges})"
        ).fetchone()
        assert route_stats is not None and edge_stats is not None
        paths, prefixes, peers = route_stats
        occurrences, unique_edges = edge_stats
    return result | {
        "unique_accepted_paths": paths,
        "unique_prefixes": prefixes,
        "unique_peers": peers,
        "observed_edge_occurrences": occurrences,
        "unique_observed_edges": unique_edges,
        "baseline_edge_count": result["output_row_counts"]["baseline_edges"],
    }


def validate_outputs(
    outputs: dict[str, Path], manifest_path: Path, config: Config
) -> dict[str, int]:
    """Check contracts, checksums, uniqueness, and event ranges against lineage."""
    manifest = read_json(manifest_path)
    if manifest.get("schema_version") != SCHEMA_VERSION:
        raise PipelineError("Missing or unsupported dataset manifest; run the pipeline")
    entries = {item["logical_dataset_name"]: item for item in manifest["datasets"]}
    counts = {}
    with duckdb.connect() as connection:
        for name, path in outputs.items():
            counts[name] = validate_parquet(path, SCHEMAS[name], config.parser.batch_rows)
            entry = entries.get(name, {})
            if entry.get("sha256") != sha256_file(path) or entry.get("row_count") != counts[name]:
                raise PipelineError(f"Manifest checksum/row count mismatch: {name}")
            table = f"read_parquet({parquet_input(path)})"
            if name in {"baseline_edges", "caida_relationships", "new_link_candidates"}:
                duplicates = connection.execute(
                    f"SELECT count(*) FROM (SELECT asn_low,asn_high FROM {table} GROUP BY ALL HAVING count(*)>1)"
                ).fetchone()
                assert duplicates is not None
                if duplicates[0]:
                    raise PipelineError(f"Duplicate normalized edge: {name}")
            if "event_time" in SCHEMAS[name].names:
                ris = config.sources.ripe_ris
                # RIB route attribute times may be older than the detection day.
                bad = connection.execute(
                    f"SELECT count(*) FROM {table} WHERE event_time >= CAST({sql_literal(ris.updates_end.isoformat())} AS TIMESTAMPTZ)"
                ).fetchone()
                assert bad is not None
                if bad[0]:
                    raise PipelineError(f"Timestamp after configured interval: {name}")
    return counts
