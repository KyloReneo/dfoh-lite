import json
import shutil
from datetime import UTC, date, datetime

import pyarrow.parquet as pq
import pytest

from dfoh.catalog import add_peeringdb, build_catalog, query_catalog
from dfoh.exceptions import PipelineError
from dfoh.ingestion.manifest import sha256_file, write_json
from dfoh.ingestion.peeringdb import ingest_peeringdb
from dfoh.preprocessing.schemas import schema, write_rows


def test_historical_endpoints_policy_and_orphans(tmp_path, monkeypatch):
    raw = tmp_path / "raw/peeringdb_2_dump_2024_04_15.json"
    raw.parent.mkdir()
    endpoints = {
        "net": [{"id": 1, "asn": 1, "name": "one"}, {"id": 1, "asn": 1},
                {"id": 2, "asn": 64512}, {"id": 3, "asn": "bad"}],
        "ix": [{"id": 10, "country": None, "city": None}],
        "fac": [{"id": 20, "name": "fac"}],
        "ixlan": [{"id": 30, "ix_id": 10}],
        "netixlan": [{"id": 40, "net_id": 1, "asn": 1, "ix_id": 10, "ixlan_id": 30,
                      "operational": True}, {"id": 41, "net_id": 99, "asn": 2, "ix_id": 99}],
        "netfac": [{"id": 50, "net_id": 1, "local_asn": 1, "fac_id": 99}],
    }
    raw.write_text(json.dumps({k: {"meta": {"generated": 1713242462}, "data": v} for k, v in endpoints.items()}))
    write_json(raw.parent / "manifest.json", {"files": {raw.name: {
        "byte_size": raw.stat().st_size, "sha256": sha256_file(raw)}}})
    out = tmp_path / "result"
    result = ingest_peeringdb(raw, out)
    q = result["quality"]
    assert q["unique_network_asns"] == 1
    assert q["counts"]["network_duplicates"] == 1
    assert q["counts"]["network_nonpublic_asn"] == 1
    assert q["counts"]["network_invalid_asn"] == 1
    assert q["counts"]["netixlan_orphan_network"] == 1
    assert q["counts"]["netfac_orphan_facility"] == 1
    assert pq.read_table(out / "peeringdb_networks.parquet").to_pylist()[0]["country"] is None
    assert result["manifest"]["status"] == "COMPLETE"
    dummy = tmp_path / "dummy.parquet"
    write_rows(dummy, [{"value": 1}], schema("value:u32"))
    catalog = tmp_path / "catalog.duckdb"
    build_catalog(catalog, tmp_path, [dict(name="dummy", path=dummy, digest=sha256_file(dummy), rows=1,
        size=None, source="test", dates=(None, None), parents="raw", manifest=raw.parent / "manifest.json")])
    assert add_peeringdb(catalog, out)["views"]["peeringdb_networks"] == 1
    relocated = tmp_path / "relocated"
    relocated.mkdir()
    shutil.copy2(catalog, relocated / catalog.name)
    shutil.copy2(dummy, relocated / dummy.name)
    shutil.copytree(out, relocated / "result")
    monkeypatch.chdir(raw.parent)
    assert query_catalog(relocated / catalog.name, "SELECT count(*) FROM peeringdb_network_ix")["rows"] == [(2,)]
    with pytest.raises(PipelineError):
        ingest_peeringdb(raw, out)
    before = datetime(2024, 4, 15, tzinfo=UTC)
    with pytest.raises(PipelineError, match="pre-observation"):
        ingest_peeringdb(raw, tmp_path / "ineligible", before=before)
    earlier = raw.parent / "peeringdb_2_dump_2024_04_14.json"
    data = json.loads(raw.read_text())
    for endpoint in data.values():
        endpoint["meta"]["generated"] = before.timestamp() - 60
    earlier.write_text(json.dumps(data))
    raw_manifest = {"files": {earlier.name: {"byte_size": earlier.stat().st_size,
                                              "sha256": sha256_file(earlier)}}}
    write_json(raw.parent / "manifest.json", raw_manifest)
    pre = tmp_path / "earlier"
    assert ingest_peeringdb(earlier, pre, snapshot=date(2024, 4, 14), before=before)["manifest"]["status"] == "COMPLETE"
    assert add_peeringdb(catalog, pre, preobservation=True)["views"]["peeringdb_networks_preobservation"] == 1


@pytest.mark.parametrize("failure", ["equal", "one_late", "missing", "wrong_cutoff"])
def test_preobservation_fails_closed(tmp_path, failure):
    before = datetime(2024, 4, 15, tzinfo=UTC)
    endpoints = {k: {"meta": {"generated": before.timestamp() - 1}, "data": []}
                 for k in ("net", "netixlan", "netfac", "ix", "ixlan", "fac")}
    if failure == "equal":
        endpoints["fac"]["meta"]["generated"] = before.timestamp()
    elif failure == "one_late":
        endpoints["netfac"]["meta"]["generated"] = before.timestamp() + 1
    elif failure == "missing":
        endpoints["net"]["meta"] = {}
    else:
        before = datetime(2024, 4, 16, tzinfo=UTC)
    source = tmp_path / "peeringdb_2_dump_2024_04_14.json"
    source.write_text(json.dumps(endpoints))
    write_json(tmp_path / "manifest.json", {"files": {source.name: {
        "byte_size": source.stat().st_size, "sha256": sha256_file(source)}}})
    out = tmp_path / "output"
    with pytest.raises(PipelineError, match="pre-observation|generation"):
        ingest_peeringdb(source, out, snapshot=date(2024, 4, 14), before=before)
    assert not out.exists()