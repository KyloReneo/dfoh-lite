"""Version 2.0.0 Arrow handoff contracts and atomic streaming writers."""

import hashlib
import json
import os
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from urllib.parse import quote

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from dfoh.constants import SCHEMA_VERSION
from dfoh.exceptions import PipelineError
from dfoh.monitoring import committed, observe


def dataset_files(path: Path) -> list[Path]:
    """Resolve only published parts; interrupted datasets are never readable."""
    if not path.is_dir():
        return [path]
    manifest = path / "_dataset.json"
    if not manifest.is_file():
        raise PipelineError(f"Unpublished partitioned dataset: {path}")
    publication = json.loads(manifest.read_text(encoding="utf-8"))
    if publication.get("schema_version") != SCHEMA_VERSION:
        raise PipelineError(f"Unsupported partition manifest schema: {path}")
    entries = publication["parts"]
    files = [path / entry["path"] for entry in entries]
    if any(not part.resolve().is_relative_to(path.resolve()) for part in files):
        raise PipelineError("Unsafe partition manifest path")
    return files


def dataset_size(path: Path) -> int:
    return sum(part.stat().st_size for part in dataset_files(path))


class PartitionWriter:
    """Bounded, deterministic parts; replay reuses identical validated parts."""

    def __init__(self, path: Path, expected: pa.Schema, batch_rows: int):
        self.path, self.expected = path, expected
        self.limit = min(batch_rows, 100000)
        self.parts: list[dict] = []
        self.indices: dict[str, int] = {}

    def write_table(self, table: pa.Table, row_group_size: int | None = None) -> None:
        for offset in range(0, table.num_rows, self.limit):
            batch = table.slice(offset, self.limit)
            for source in dict.fromkeys(batch["source_file"].to_pylist()):
                if not source or source in {".", ".."}:
                    raise PipelineError("Invalid source filename partition")
                selected = batch.filter(pc.equal(batch["source_file"], source))
                index = self.indices.get(source, 0)
                self.indices[source] = index + 1
                destination = self.path / quote(source, safe="") / f"part-{index:08d}.parquet"
                destination.parent.mkdir(parents=True, exist_ok=True)
                # Compare bounded Arrow values, not file encodings or dataset-sized lists.
                reuse = False
                if destination.is_file():
                    try:
                        validate_parquet(destination, self.expected, self.limit)
                        if pq.ParquetFile(destination).metadata.num_rows <= self.limit:
                            reuse = pq.read_table(destination).equals(selected, check_metadata=False)
                    except (OSError, pa.ArrowException, PipelineError):
                        pass
                if not reuse:
                    with atomic_writer(destination, self.expected, self.limit) as writer:
                        writer.write_table(selected, row_group_size=min(row_group_size or self.limit, self.limit))
                digest = hashlib.sha256()
                with destination.open("rb") as handle:
                    for chunk in iter(lambda: handle.read(1048576), b""):
                        digest.update(chunk)
                self.parts.append({"path": destination.relative_to(self.path).as_posix(),
                                   "rows": selected.num_rows, "sha256": digest.hexdigest()})
                if reuse:
                    committed(destination)

    def publish(self) -> None:
        if not self.parts:
            destination = self.path / "_empty" / "part-00000000.parquet"
            if not destination.exists():
                with atomic_writer(destination, self.expected, self.limit):
                    pass
            validate_parquet(destination, self.expected, self.limit)
            self.parts.append({"path": "_empty/part-00000000.parquet", "rows": 0})
        from dfoh.ingestion.manifest import write_json

        write_json(self.path / "_dataset.json", {"schema_version": SCHEMA_VERSION, "parts": self.parts})

TYPES = {
    "s": pa.string(),
    "u8": pa.uint8(),
    "u16": pa.uint16(),
    "u32": pa.uint32(),
    "u64": pa.uint64(),
    "i8": pa.int8(),
    "b": pa.bool_(),
    "d": pa.date32(),
    "t": pa.timestamp("us", tz="UTC"),
    "path": pa.list_(pa.uint32()),
}


def schema(specification: str) -> pa.Schema:
    """Build an explicit schema; a '?' marks a nullable field."""
    fields = []
    for item in specification.split():
        name, kind = item.split(":")
        fields.append(pa.field(name.rstrip("?"), TYPES[kind], nullable=name.endswith("?")))
    return pa.schema(fields, metadata={b"schema_version": SCHEMA_VERSION.encode()})


CAIDA = schema(
    "snapshot_date:d asn1:u32 asn2:u32 asn_low:u32 asn_high:u32 relationship:i8 source:s source_file:s source_sha256:s"
)
BASELINE = CAIDA
MRT = schema(
    "event_time:t collector:s record_type:s message_type:s peer_asn?:u32 peer_ip?:s prefix:s as_path_raw?:s next_hop?:s source_file:s source_sha256:s"
)
ROUTES = schema(
    "event_time:t event_date:d collector:s peer_asn?:u32 peer_ip?:s prefix:s prefix_length:u8 address_family:s message_type:s as_path?:path origin_asn?:u32 path_length?:u16 next_hop?:s path_id?:s observation_id?:s path_sequence_id?:s source_file:s source_sha256:s normalization_flags:s"
)
REJECTED = schema(
    "event_time:t collector:s peer_asn?:u32 prefix:s as_path_raw?:s drop_reason:s source_file:s"
)
EDGES = schema(
    "event_time:t event_date:d collector:s peer_asn?:u32 prefix:s origin_asn:u32 path_id:s observation_id:s path_sequence_id:s hop_index:u16 left_asn:u32 right_asn:u32 asn_low:u32 asn_high:u32 direction_key:s is_origin_adjacent:b source_file:s"
)
CANDIDATES = schema(
    "detection_date:d asn_low:u32 asn_high:u32 first_seen:t last_seen:t observation_count:u64 unique_prefix_count:u32 unique_origin_count:u32 unique_peer_count:u32 unique_path_count:u32 unique_observation_count:u64 origin_adjacent_count:u64 seen_low_to_high:b seen_high_to_low:b is_bidirectional:b baseline_snapshot:d baseline_source:s baseline_file:s pipeline_run_id:s"
)
CANDIDATE_PATHS = schema(
    "detection_date:d asn_low:u32 asn_high:u32 path_id:s observation_id:s path_sequence_id:s event_time:t collector:s peer_asn?:u32 prefix:s origin_asn:u32 as_path:path candidate_hop:u16 candidate_at_origin:b source_file:s pipeline_run_id:s"
)
ATTACKS = schema(
    "sample_id:s base_path_id:s attacker_asn:u32 victim_asn:u32 original_path:path forged_path:path forged_asn_low:u32 forged_asn_high:u32 attack_type:s label:u8 generation_seed:u64 validation_status:s"
)
SCHEMAS = {
    "caida_relationships": CAIDA,
    "baseline_edges": BASELINE,
    "mrt_records": MRT,
    "routes_clean": ROUTES,
    "rejected_paths": REJECTED,
    "observed_edges": EDGES,
    "new_link_candidates": CANDIDATES,
    "candidate_paths": CANDIDATE_PATHS,
}


def validate_table(table: pa.Table, expected: pa.Schema) -> None:
    """Reject column/type mismatches or null mandatory values."""
    if not table.schema.equals(expected, check_metadata=False):
        raise PipelineError(f"Schema mismatch: expected {expected}, got {table.schema}")
    for field in expected:
        if not field.nullable and table[field.name].null_count:
            raise PipelineError(f"Null mandatory column: {field.name}")
    if "asn_low" in table.column_names:
        invalid_edges = pc.call_function("greater_equal", [table["asn_low"], table["asn_high"]])
        if pc.call_function("any", [invalid_edges]).as_py():
            raise PipelineError("Edges must satisfy asn_low < asn_high")


def validate_parquet(path: Path, expected: pa.Schema, batch_rows: int = 10000) -> int:
    """Validate metadata and all batches without loading the dataset at once."""
    if path.is_dir():
        from dfoh.ingestion.manifest import sha256_file

        entries = json.loads((path / "_dataset.json").read_text(encoding="utf-8"))["parts"]
        count = 0
        for part, entry in zip(dataset_files(path), entries, strict=True):
            rows = validate_parquet(part, expected, batch_rows)
            if rows > 100000 or rows != entry["rows"]:
                raise PipelineError(f"Invalid partition row count: {part}")
            if "sha256" in entry and sha256_file(part) != entry["sha256"]:
                raise PipelineError(f"Partition checksum mismatch: {part}")
            count += rows
        return count
    with pq.ParquetFile(path) as parquet:
        if (parquet.schema_arrow.metadata or {}).get(b"schema_version") != SCHEMA_VERSION.encode():
            raise PipelineError(f"Missing or unsupported schema version: {path.name}")
        if not parquet.schema_arrow.equals(expected, check_metadata=False):
            raise PipelineError(f"Schema mismatch: {path.name}")
        for batch in parquet.iter_batches(batch_size=batch_rows):
            validate_table(pa.Table.from_batches([batch]), expected)
        row_count = parquet.metadata.num_rows
    if expected.equals(BASELINE) or expected.equals(CANDIDATES):
        import duckdb

        with duckdb.connect() as connection:
            duplicate = connection.execute(
                "SELECT count(*) FROM ("
                "SELECT asn_low, asn_high FROM read_parquet(?) "
                "GROUP BY asn_low, asn_high HAVING count(*) > 1)",
                [str(path)],
            ).fetchone()
            if duplicate and duplicate[0]:
                raise PipelineError(f"Duplicate normalized edge: {path.name}")
    return row_count


@contextmanager
def dataset_writer(path: Path, expected: pa.Schema, batch_rows: int = 100000) -> Iterator[Any]:
    """Legacy files stay supported; directory publication is a final manifest commit."""
    if path.suffix == ".parquet" and not path.is_dir():
        with atomic_writer(path, expected, batch_rows) as writer:
            yield writer
        return
    path.mkdir(parents=True, exist_ok=True)
    (path / "_dataset.json").unlink(missing_ok=True)
    writer = PartitionWriter(path, expected, batch_rows)
    yield writer
    # Remove obsolete parts only after every new part succeeds, before commit.
    keep = {entry["path"] for entry in writer.parts}
    for part in path.rglob("*.parquet"):
        if part.relative_to(path).as_posix() not in keep:
            part.unlink()
    writer.publish()


@contextmanager
def atomic_writer(path: Path, expected: pa.Schema, row_group_size: int = 100000) -> Iterator[Any]:
    """Publish only closed, schema-validated Parquet; preserve old output on failure."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    try:
        with pq.ParquetWriter(temporary, expected, compression="zstd") as writer:
            yield writer
        validate_parquet(temporary, expected, row_group_size)
        # Windows requires a writable descriptor for os.fsync/_commit.
        with temporary.open("r+b") as handle:
            os.fsync(handle.fileno())
        temporary.replace(path)
        committed(path)
    finally:
        temporary.unlink(missing_ok=True)


def write_rows(
    path: Path, rows: Iterable[dict], expected: pa.Schema, batch_rows: int = 100000
) -> int:
    """Incrementally encode mappings with exact types and bounded buffers."""
    count = 0
    batch = []
    with dataset_writer(path, expected, batch_rows) as writer:
        for row in rows:
            batch.append(row)
            if len(batch) >= batch_rows:
                observe(processed_elements=count + len(batch), source_file=row.get("source_file"))
                writer.write_table(
                    pa.Table.from_pylist(batch, schema=expected), row_group_size=batch_rows
                )
                count += len(batch)
                observe(processed_elements=count)
                batch.clear()
        if batch:
            observe(processed_elements=count + len(batch), source_file=batch[-1].get("source_file"))
            writer.write_table(
                pa.Table.from_pylist(batch, schema=expected), row_group_size=batch_rows
            )
            count += len(batch)
        observe(processed_elements=count)
    return count


def iter_rows(path: Path, batch_rows: int = 100000) -> Iterator[dict]:
    """Read rows in bounded Arrow batches."""
    for part in dataset_files(path):
        with pq.ParquetFile(part) as parquet:
            for batch in parquet.iter_batches(batch_size=batch_rows):
                yield from batch.to_pylist()
