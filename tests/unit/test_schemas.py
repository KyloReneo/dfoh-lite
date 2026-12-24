import json
from contextlib import contextmanager
from datetime import date

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from dfoh.exceptions import PipelineError
from dfoh.preprocessing.schemas import (
    BASELINE,
    CANDIDATES,
    EDGES,
    ROUTES,
    SCHEMAS,
    atomic_writer,
    iter_rows,
    schema,
    validate_parquet,
    validate_table,
    write_rows,
)


@pytest.mark.parametrize("stop_early", [False, True])
def test_iter_rows_closes_reader(tmp_path, monkeypatch, stop_early):
    path = tmp_path / "rows.parquet"
    expected = schema("value:u32")
    rows = [{"value": 1}, {"value": 2}]
    write_rows(path, rows, expected, batch_rows=1)
    real_parquet_file = pq.ParquetFile
    closed = []

    @contextmanager
    def tracked_reader(*args, **kwargs):
        with real_parquet_file(*args, **kwargs) as reader:
            try:
                yield reader
            finally:
                closed.append(True)

    monkeypatch.setattr("dfoh.preprocessing.schemas.pq.ParquetFile", tracked_reader)
    iterator = iter_rows(path, batch_rows=1)
    if stop_early:
        assert next(iterator) == rows[0]
        assert closed == []
        iterator.close()
    else:
        assert list(iterator) == rows
    assert closed == [True]
    # Windows rejects deletion if the underlying reader still holds the file.
    path.unlink()


def test_exact_contracts():
    assert (
        ROUTES.names
        == "event_time event_date collector peer_asn peer_ip prefix prefix_length address_family message_type as_path origin_asn path_length next_hop path_id observation_id path_sequence_id source_file source_sha256 normalization_flags".split()
    )
    assert (
        EDGES.names
        == "event_time event_date collector peer_asn prefix origin_asn path_id observation_id path_sequence_id hop_index left_asn right_asn asn_low asn_high direction_key is_origin_adjacent source_file".split()
    )
    assert CANDIDATES.field("observation_count").type == pa.uint64()
    assert ROUTES.field("event_time").type == pa.timestamp("us", tz="UTC")
    assert ROUTES.field("as_path").type == pa.list_(pa.uint32())
    assert ROUTES.field("prefix_length").type == pa.uint8()
    for expected in SCHEMAS.values():
        validate_table(pa.Table.from_pylist([], schema=expected), expected)


def test_partition_interruption_and_part_reuse(tmp_path):
    from dfoh.preprocessing.schemas import dataset_files, dataset_writer

    expected = schema("source_file:s value:u32")
    path = tmp_path / "partitioned"
    table = pa.Table.from_pylist([{"source_file": "real.mrt.gz", "value": i} for i in range(7)], schema=expected)
    with pytest.raises(RuntimeError, match="interrupted"):
        with dataset_writer(path, expected, 3) as writer:
            writer.write_table(table.slice(0, 3))
            raise RuntimeError("interrupted")
    assert not (path / "_dataset.json").exists()
    with pytest.raises(PipelineError, match="Unpublished"):
        dataset_files(path)
    part = next(path.rglob("*.parquet"))
    timestamp = part.stat().st_mtime_ns
    with dataset_writer(path, expected, 3) as writer:
        writer.write_table(table)
    assert part.stat().st_mtime_ns == timestamp
    assert [pq.ParquetFile(p).metadata.num_rows for p in dataset_files(path)] == [3, 3, 1]
    assert validate_parquet(path, expected) == 7
    assert not list(path.rglob("*.tmp"))


def test_processing_respects_batch_limit(config, fixtures, tmp_path, monkeypatch):
    from dfoh.models import MRTRecord
    from dfoh.preprocessing.edges import build_edges
    from dfoh.preprocessing.routes import preprocess_routes
    from dfoh.preprocessing.schemas import MRT

    limit = 2
    real_reader = pq.ParquetFile
    real_writer = pq.ParquetWriter
    reads, writes = [], []

    class Reader:
        def __init__(self, *args, **kwargs):
            self.reader = real_reader(*args, **kwargs)

        def __enter__(self):
            return self

        def __exit__(self, *args):
            self.reader.close()

        def __getattr__(self, name):
            return getattr(self.reader, name)

        def iter_batches(self, batch_size=65536, **kwargs):
            assert batch_size <= limit
            for batch in self.reader.iter_batches(batch_size=batch_size, **kwargs):
                reads.append(batch.num_rows)
                assert batch.num_rows <= limit
                yield batch

    class Writer:
        def __init__(self, *args, **kwargs):
            self.writer = real_writer(*args, **kwargs)

        def __enter__(self):
            return self

        def __exit__(self, *args):
            self.writer.close()

        def write_table(self, table, row_group_size=None):
            assert table.num_rows <= limit
            assert row_group_size <= limit
            writes.append(table.num_rows)
            self.writer.write_table(table, row_group_size=row_group_size)

    monkeypatch.setattr(pq, "ParquetFile", Reader)
    monkeypatch.setattr(pq, "ParquetWriter", Writer)
    rows = [MRTRecord.model_validate(json.loads(line)).model_dump() | {"source_sha256": "a" * 64}
            for line in (fixtures / "mrt_records_sample.jsonl").read_text().splitlines()]
    source, clean, rejected = (tmp_path / name for name in ("mrt.parquet", "routes.parquet", "rejected.parquet"))
    write_rows(source, rows * 3, MRT, limit)
    # A larger storage preference must not override the processing batch limit.
    config.storage.parquet_row_group_size = 100000
    metrics = preprocess_routes(source, clean, rejected, config)
    assert metrics["accepted_paths"] == 9
    assert metrics["rejected_paths"] == 3
    assert build_edges(clean, tmp_path / "edges.parquet", limit) == 12
    assert max(reads) == max(writes) == limit


def test_bad_table():
    with pytest.raises(PipelineError, match="Schema mismatch"):
        validate_table(pa.table({"wrong": [1]}), ROUTES)
    table = pa.Table.from_pylist([{}], schema=ROUTES)
    with pytest.raises(PipelineError, match="Null mandatory"):
        validate_table(table, ROUTES)


def test_atomic_failure(tmp_path):
    path = tmp_path / "routes.parquet"
    write_rows(path, [], ROUTES)
    original = path.read_bytes()
    with pytest.raises(RuntimeError):
        with atomic_writer(path, ROUTES):
            raise RuntimeError("interrupted")
    assert path.read_bytes() == original
    assert not list(tmp_path.glob("*.tmp"))
    with pytest.raises(PipelineError):
        validate_parquet(path, EDGES)


@pytest.mark.parametrize("version", [None, b"0.0.0"])
def test_parquet_schema_version(tmp_path, version):
    path = tmp_path / "routes.parquet"
    metadata = {} if version is None else {b"schema_version": version}
    table = pa.Table.from_pylist([], schema=ROUTES).replace_schema_metadata(metadata)
    pq.write_table(table, path)
    with pytest.raises(PipelineError, match="schema version"):
        validate_parquet(path, ROUTES)


def test_duplicate_edges_preserve_published_output(tmp_path):
    path = tmp_path / "baseline's.parquet"
    row = {
        "snapshot_date": date(2024, 4, 1),
        "asn1": 1,
        "asn2": 2,
        "asn_low": 1,
        "asn_high": 2,
        "relationship": -1,
        "source": "synthetic",
        "source_file": "fixture.txt",
        "source_sha256": "a" * 64,
    }
    write_rows(path, [row], BASELINE)
    original = path.read_bytes()
    # A one-row batch size puts the duplicate in a separate row group.
    with pytest.raises(PipelineError, match="Duplicate normalized edge"):
        write_rows(path, [row, row], BASELINE, batch_rows=1)
    assert path.read_bytes() == original
    assert not list(tmp_path.glob("*.tmp"))


def test_fsync_failure_preserves_published_output(tmp_path, monkeypatch):
    path = tmp_path / "routes.parquet"
    write_rows(path, [], ROUTES)
    original = path.read_bytes()

    def fail_sync(descriptor):
        raise OSError("synthetic fsync failure")

    monkeypatch.setattr("dfoh.preprocessing.schemas.os.fsync", fail_sync)
    with pytest.raises(OSError, match="synthetic fsync failure"):
        write_rows(path, [], ROUTES)
    assert path.read_bytes() == original
    assert not list(tmp_path.glob("*.tmp"))
