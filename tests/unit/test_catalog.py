"""Views-only catalog relocates with its published Parquet bundle."""

import shutil

import pyarrow as pa
import pytest

from dfoh.catalog import build_catalog, query_catalog, validate_catalog
from dfoh.exceptions import PipelineError
from dfoh.ingestion.manifest import sha256_file
from dfoh.preprocessing.schemas import schema, write_rows


def test_relocated_catalog_and_unlisted_parts(tmp_path, monkeypatch):
    bundle = tmp_path / "bundle"
    dataset = bundle / "parts"
    expected = schema("source_file:s value:u32")
    write_rows(dataset, [{"source_file": "updates.gz", "value": 7}], expected, 1)
    (dataset / "unlisted.parquet").write_bytes(b"never read")
    manifest = dataset / "_dataset.json"
    specs = [dict(name="sample", path=dataset, digest=sha256_file(dataset), rows=1, size=None,
                  source="test", dates=("2024-04-15", "2024-04-15"), parents="raw", manifest=manifest)]
    catalog = bundle / "sample.duckdb"
    assert build_catalog(catalog, tmp_path, specs)["physical_tables"] == 0
    moved = tmp_path / "moved"
    shutil.copytree(bundle, moved)
    monkeypatch.chdir(tmp_path)
    assert query_catalog(moved / "sample.duckdb", "SELECT value FROM sample")["rows"] == [(7,)]
    assert validate_catalog(moved / "sample.duckdb")["views"] == {"sample": 1}
    with pytest.raises(PipelineError, match="read-only"):
        query_catalog(catalog, "CREATE TABLE forbidden AS SELECT 1")
    with pytest.raises(PipelineError, match="already exists"):
        build_catalog(catalog, tmp_path, specs)


def test_corrupt_part_rejected(tmp_path):
    dataset = tmp_path / "parts"
    write_rows(dataset, [{"source_file": "update", "value": 7}], schema("source_file:s value:u32"), 1)
    digest = sha256_file(dataset)
    next(dataset.rglob("*.parquet")).write_bytes(b"broken")
    spec = dict(name="sample", path=dataset, digest=digest, rows=1, size=None, source="test",
                dates=(None, None), parents="raw", manifest=dataset / "_dataset.json")
    with pytest.raises((PipelineError, pa.ArrowInvalid)):
        build_catalog(tmp_path / "catalog.duckdb", tmp_path, [spec])
    assert not (tmp_path / "catalog.duckdb").exists()