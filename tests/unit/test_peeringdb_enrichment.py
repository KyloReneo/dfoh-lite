import shutil

import pyarrow.parquet as pq
import pytest

from dfoh.exceptions import PipelineError
from dfoh.ingestion.manifest import read_json, sha256_file, write_json
from dfoh.ingestion.peeringdb import SCHEMAS
from dfoh.preprocessing.peeringdb_enrichment import enrich_peeringdb, load_presence, pair_features
from dfoh.preprocessing.schemas import schema, write_rows


def pdb_snapshot(path, snapshot="2024-04-13"):
    tables = {
        "networks": [dict(peeringdb_network_id=i, asn=i, name=str(i), country=None,
                          policy_general="Open" if i == 1 else None, status="ok") for i in (1, 2, 3)],
        "exchanges": [dict(ix_id=10, name="x", country=" Us ", city=" City "),
                      dict(ix_id=11, name="different", country="us", city="city")],
        "facilities": [dict(facility_id=20, name="f", country=None, city=None)],
        "network_ix": [dict(membership_id=i, peeringdb_network_id=i, asn=i,
                            ix_id=10 if i == 1 else 11, ixlan_id=30, operational=True, status="ok") for i in (1, 2)],
        "network_facility": [dict(membership_id=i, peeringdb_network_id=i, asn=i,
                                  facility_id=20, local_asn=i, status="ok") for i in (1, 2)],
    }
    outputs = {}
    for key, rows in tables.items():
        p = path / f"peeringdb_{key}.parquet"
        write_rows(p, rows, SCHEMAS[key])
        outputs[key] = dict(path=p.name, rows=len(rows), size_bytes=p.stat().st_size, sha256=sha256_file(p))
    write_json(path / "quality_report.json", {"generation_timestamps": {"net": 1713069653}})
    write_json(path / "dataset_manifest.json", dict(status="COMPLETE", snapshot_date=snapshot,
        latest_generation_utc="2024-04-14T04:51:21+00:00", eligibility_cutoff="2024-04-15T00:00:00+00:00",
        outputs=outputs, quality_report_sha256=sha256_file(path / "quality_report.json"),
        source={"files": {"snapshot.json": {"sha256": "a" * 64}}}))
    (path / "preobservation_audit.md").write_text("verified fixture")


def test_exact_ids_normalization_and_nulls(tmp_path):
    pdb_snapshot(tmp_path / "pdb")
    data = load_presence(tmp_path / "pdb")
    pair = pair_features(data, 1, 2)
    assert pair["shared_ix_ids"] == [] and pair["shared_ix_count"] == 0
    assert pair["same_ix_country"] is True and pair["same_ix_city"] is True
    assert pair["shared_facility_ids"] == [20] and pair["shared_facility_count"] == 1
    assert pair["same_facility_country"] is None
    assert pair_features(data, 1, 3)["shared_ix_count"] == 0  # Found network with empty memberships.
    absent = pair_features(data, 1, 999)
    assert absent["shared_ix_count"] is None and absent["shared_ix_ids"] == []
    assert absent["asn_high_policy_general"] is None
    assert absent["peeringdb_coverage_status"] == "one_missing"


def test_export_preserves_multiset_and_rejects_late_snapshot(tmp_path):
    pre, later, export = tmp_path / "pre", tmp_path / "later", tmp_path / "export"
    pdb_snapshot(pre)
    pdb_snapshot(later, "2024-04-15")
    with pytest.raises(PipelineError, match="April 13"):
        load_presence(later)
    write_rows(export / "dfoh_new_edges.parquet", [dict(asn_low=1, asn_high=2)], schema("asn_low:u32 asn_high:u32"))
    row = dict(asn_low=1, asn_high=2, peer_asn=3, origin_asn=2, left_asn=1, right_asn=2,
               as_path=[3, 1, 2], observation_id="x", source_file="updates.gz")
    write_rows(export / "dfoh_new_edge_evidence.parquet", [row, row], schema(
        "asn_low:u32 asn_high:u32 peer_asn?:u32 origin_asn:u32 left_asn:u32 right_asn:u32 as_path:path observation_id:s source_file:s"))
    outputs = {key: {"sha256": sha256_file(export / f"{key}.parquet")}
               for key in ("dfoh_new_edges", "dfoh_new_edge_evidence")}
    write_json(export / "dfoh_export_manifest.json", dict(status="COMPLETE", outputs=outputs))
    out = tmp_path / "enriched"
    manifest = enrich_peeringdb(export, pre, later, out, expected=(1, 2))
    assert manifest["original_duplicates"]["dfoh_new_edge_evidence"] == {"excess_rows": 1, "groups": 1}
    rows = pq.read_table(out / "dfoh_new_edge_evidence_peeringdb.parquet").to_pylist()
    assert rows[0] == rows[1] and rows[0]["as_path_in_peeringdb"] == [True, True, True]
    assert read_json(out / "peeringdb_enrichment_manifest.json")["status"] == "COMPLETE"
    assert read_json(out / "peeringdb_sensitivity.json")["candidate_pair_count"] == 0
    relocated = tmp_path / "copy"
    shutil.copytree(out, relocated)
    assert pq.read_table(relocated / "dfoh_new_edges_peeringdb.parquet").num_rows == 1