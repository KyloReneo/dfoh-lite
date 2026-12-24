"""Compare validated historical PDB outputs without enriching candidate records."""

import argparse
import json
from pathlib import Path

import pyarrow.parquet as pq

from dfoh.ingestion.manifest import read_json, sha256_file, write_json


def compare(earlier: Path, later: Path, evidence_directory: Path) -> dict:
    tables = ("networks", "network_ix", "network_facility", "exchanges", "facilities")
    data = {}
    for directory in (earlier, later):
        m = read_json(directory / "dataset_manifest.json")
        if m["status"] != "COMPLETE":
            raise ValueError("Comparison requires complete publications")
        data[directory] = {}
        for key in tables:
            e = m["outputs"][key]
            p = directory / e["path"]
            if sha256_file(p) != e["sha256"]:
                raise ValueError("Comparison input checksum mismatch")
            data[directory][key] = pq.read_table(p).to_pylist()
    candidates = pq.read_table(evidence_directory / "dfoh_new_edges.parquet").to_pylist()
    evidence = pq.read_table(evidence_directory / "dfoh_new_edge_evidence.parquet").to_pylist()
    endpoint_asns = {r[k] for r in candidates for k in ("asn_low", "asn_high")}
    role_asns = {
        "peer": {r["peer_asn"] for r in evidence if r["peer_asn"] is not None},
        "origin": {r["origin_asn"] for r in evidence},
        "path": {a for r in evidence for a in r["as_path"]},
    }
    affected = set()
    result = {}
    for key in tables:
        rows_a, rows_b = data[earlier][key], data[later][key]
        field = {"networks": "peeringdb_network_id", "network_ix": "membership_id",
                 "network_facility": "membership_id", "exchanges": "ix_id", "facilities": "facility_id"}[key]
        a, b = {r[field]: r for r in rows_a}, {r[field]: r for r in rows_b}
        added, removed = b.keys() - a.keys(), a.keys() - b.keys()
        changed = {i for i in a.keys() & b.keys() if a[i] != b[i]}
        for mapping, ids in ((a, removed | changed), (b, added | changed)):
            for i in ids:
                row = mapping[i]
                if "asn" in row:
                    affected.add(row["asn"])
                elif key in {"exchanges", "facilities"}:
                    membership = "network_ix" if key == "exchanges" else "network_facility"
                    ref = "ix_id" if key == "exchanges" else "facility_id"
                    for snapshot in data.values():
                        affected.update(r["asn"] for r in snapshot[membership] if r[ref] == i)
        result[key] = dict(added_ids=sorted(added), removed_ids=sorted(removed), changed_ids=sorted(changed),
                           added=len(added), removed=len(removed), changed=len(changed))
        if key == "networks":
            as_a, as_b = {r["asn"] for r in rows_a}, {r["asn"] for r in rows_b}
            result[key].update(added_asns=sorted(as_b - as_a), removed_asns=sorted(as_a - as_b))
        if key in {"network_ix", "network_facility"}:
            fields = ("asn", "ix_id", "ixlan_id") if key == "network_ix" else ("asn", "facility_id")
            sa = {tuple(r[f] for f in fields) for r in rows_a}
            sb = {tuple(r[f] for f in fields) for r in rows_b}
            result[key].update(logical_memberships_added=len(sb - sa), logical_memberships_removed=len(sa - sb))
    return dict(direction="earlier to April 15", tables=result,
                affected_candidate_endpoint_asns=sorted(endpoint_asns & affected),
                affected_evidence_asns={role: sorted(asns & affected) for role, asns in role_asns.items()},
                affected_candidate_pairs=sum(bool({r["asn_low"], r["asn_high"]} & affected) for r in candidates),
                affected_evidence_rows=sum(bool(set(r["as_path"]) | {r["peer_asn"], r["origin_asn"]})
                                           and bool((set(r["as_path"]) | {r["peer_asn"], r["origin_asn"]}) & affected)
                                           for r in evidence),
                affected_all_asns=sorted(affected),
                interpretation="Differences in retained schemas/statuses and membership sets; not a causal feature or candidate enrichment")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--earlier", type=Path, required=True)
    parser.add_argument("--later", type=Path, required=True)
    parser.add_argument("--evidence-directory", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.output.exists():
        parser.error("Output already exists; refusing to overwrite comparison results")
    result = compare(args.earlier, args.later, args.evidence_directory)
    write_json(args.output, result)
    print(json.dumps(result, indent=2))