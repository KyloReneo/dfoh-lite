import bz2
import shutil
from datetime import date

import pyarrow.parquet as pq
import pytest

from dfoh.catalog import add_customer_cones, build_catalog, query_catalog
from dfoh.exceptions import PipelineError
from dfoh.ingestion.customer_cones import ingest_customer_cones
from dfoh.ingestion.manifest import sha256_file, write_json
from dfoh.preprocessing.schemas import schema, write_rows


def test_ingestion_policy_and_portable_catalog(tmp_path, monkeypatch):
    source = tmp_path / "raw/20240401.ppdc-ases.txt.bz2"
    source.parent.mkdir()
    source.write_bytes(bz2.compress(b"# inferred clique:\n# total size: 4\n1 1 2 2 64512 0 bad\n2\n2 3\n64512 3\n"))
    write_json(source.parent / "manifest.json", {"files": {source.name: {
        "original_url": "https://example.org/" + source.name,
        "byte_size": source.stat().st_size, "sha256": sha256_file(source)}}})
    out = tmp_path / "data/cones"
    result = ingest_customer_cones(source, out)
    rows = pq.read_table(out / "customer_cones.parquet").to_pylist()
    assert [(r["asn"], r["customer_cone_size"]) for r in rows] == [(1, 2), (2, 0)]
    counts = result["quality"]["counts"]
    assert counts["duplicate_members"] == counts["duplicate_provider_rows"] == 1
    assert counts["member_private"] == counts["member_reserved"] == counts["member_invalid"] == 1
    assert counts["empty_valid_cones"] == 1
    dummy = tmp_path / "data/dummy.parquet"
    write_rows(dummy, [{"value": 1}], schema("value:u32"))
    catalog = tmp_path / "data/prototype.duckdb"
    build_catalog(catalog, tmp_path, [dict(name="dummy", path=dummy, digest=sha256_file(dummy), rows=1,
        size=None, source="test", dates=(None, None), parents="none", manifest=source.parent / "manifest.json")])
    assert add_customer_cones(catalog, out)["views"]["customer_cones"] == 2
    moved = tmp_path / "relocated"
    shutil.copytree(tmp_path / "data", moved)
    monkeypatch.chdir(tmp_path / "raw")
    assert query_catalog(moved / "prototype.duckdb", "SELECT count(*) FROM customer_cones")["rows"] == [(2,)]
    with pytest.raises(PipelineError):
        ingest_customer_cones(source, tmp_path / "bad", snapshot=date(2024, 5, 1))