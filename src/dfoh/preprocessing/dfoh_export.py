"""Explicit new-edge handoff; no classification, enrichment or new ingestion."""

import json
import re
from collections import Counter, defaultdict
from datetime import date
from pathlib import Path

from dfoh.config import FilterConfig
from dfoh.exceptions import PipelineError
from dfoh.ingestion.manifest import read_json, sha256_file, utc_now, write_json
from dfoh.paths import manifest_reference
from dfoh.preprocessing.aspath import normalize_as_path
from dfoh.preprocessing.candidates import KNOWN_TOPOLOGY
from dfoh.preprocessing.schemas import (
    CANDIDATE_PATHS,
    CANDIDATES,
    EDGES,
    ROUTES,
    iter_rows,
    schema,
    validate_parquet,
    write_rows,
)

NEW_EDGES = schema(
    "asn_low:u32 asn_high:u32 first_seen:t last_seen:t observation_count:u64 "
    "unique_path_count:u32 unique_prefix_count:u32 unique_peer_count:u32 "
    "origin_adjacent_count:u64 seen_low_to_high:b seen_high_to_low:b "
    "known_in_caida:b known_in_rib:b caida_snapshot_date:d rib_snapshot_date:d "
    "caida_baseline_sha256:s rib_source_sha256:s rib_config_schema_fingerprint:s "
    "known_topology_sha256:s recurrence_status:s classification_status:s"
)
EVIDENCE = schema(
    "asn_low:u32 asn_high:u32 left_asn:u32 right_asn:u32 candidate_hop:u16 "
    "candidate_at_origin:b event_time:t prefix:s peer_asn?:u32 peer_ip?:s collector:s "
    "origin_asn:u32 as_path:path path_sequence_id:s observation_id:s source_file:s"
)
RECURRENT_EDGES = schema(
    " ".join(f"{field.name}{'?' if field.nullable else ''}:" + {
        "uint32": "u32", "uint64": "u64", "bool": "b", "string": "s",
        "date32[day]": "d", "timestamp[us, tz=UTC]": "t",
    }[str(field.type)] for field in NEW_EDGES)
    + " unique_source_file_count:u32 distinct_five_minute_intervals:u32 distinct_interval_count:u32"
)
RECURRENT_EVIDENCE = EVIDENCE.append(schema("five_minute_interval:t").field(0))
READINESS = {
    "READY": ["normalized link", "complete AS path", "timestamp", "prefix", "peer ASN",
              "collector/file", "origin ASN", "first/last seen", "support counts", "topology provenance"],
    "DERIVED": ["directed endpoints from update edges/path hop", "peer IP from detailed update routes"],
    "NOT_EVALUATED": ["recurrence", "classification"],
    "MISSING": ["customer cone", "PeeringDB", "IRR/RADb", "multi-day evidence"],
}


def _require(condition: bool, message: str) -> None:
    if not condition:
        raise PipelineError(message)


def export_new_edges(candidate_directory: Path, routes: Path, edges: Path, checkpoint: Path,
                     output_directory: Path, *, expected_candidates: int | None = None,
                     expected_evidence: int | None = None, recurrence_30m: bool = False,
                     filters: FilterConfig | None = None) -> dict:
    """Validate first; preserve canonical multiplicity and reject ambiguous recovery.

    Optional counts are caller assertions, not dataset-size requirements. Pass
    the run filters to validate evidence under the same normalization policy.
    Detailed update inputs are scanned in batches, retaining only matching
    candidate observations in memory.
    """
    filters = filters if filters is not None else FilterConfig()
    manifest_path = candidate_directory / "known_topology.manifest.json"
    handoff = read_json(manifest_path)
    state = read_json(checkpoint)
    evidence_input = candidate_directory / "candidate_paths.parquet"
    if not evidence_input.exists():
        evidence_input = candidate_directory / "candidate_paths"
    files = {
        "candidate_sha256": (candidate_directory / "new_link_candidates.parquet", CANDIDATES),
        "evidence_sha256": (evidence_input, CANDIDATE_PATHS),
        "topology_sha256": (candidate_directory / "known_topology.parquet", KNOWN_TOPOLOGY),
        "update_routes_sha256": (routes, ROUTES), "update_edges_sha256": (edges, EDGES),
    }
    for key, (path, expected) in files.items():
        _require(sha256_file(path) == handoff.get(key), f"Input checksum mismatch: {path}")
        validate_parquet(path, expected)
    for name, path in (("routes_clean", routes), ("observed_edges", edges)):
        _require(any(s.get("status") != "pending" and s.get("checksums", {}).get(name) == sha256_file(path)
                     for s in state.values()), f"Update checkpoint mismatch: {name}")
    rib_manifest_path = manifest_reference(handoff["compact_rib_manifest"], manifest_path)
    rib_manifest = read_json(rib_manifest_path)
    _require(rib_manifest == handoff["compact_rib_identity"] and rib_manifest["status"] == "COMPLETE",
             "RIB provenance manifest changed")
    source_name = rib_manifest["source_path"].replace("\\", "/").rsplit("/", 1)[-1]
    rib_date = date.fromisoformat(f"{source_name.split('.')[1][:4]}-{source_name.split('.')[1][4:6]}-{source_name.split('.')[1][6:8]}")
    candidates = list(iter_rows(files["candidate_sha256"][0]))
    evidence = list(iter_rows(files["evidence_sha256"][0]))
    _require((expected_candidates is None or len(candidates) == expected_candidates)
             and (expected_evidence is None or len(evidence) == expected_evidence),
             "Unexpected candidate/evidence row counts")
    keys = {(r["asn_low"], r["asn_high"]) for r in candidates}
    _require(len(keys) == len(candidates), "Duplicate candidate keys")
    for row in iter_rows(files["topology_sha256"][0]):
        _require((row["asn_low"], row["asn_high"]) not in keys, "Candidate is known topology")
    ids = {(r["observation_id"], r["source_file"]) for r in evidence}
    route_lookup: dict[tuple, list] = defaultdict(list)
    for row in iter_rows(routes):
        route_key = row["observation_id"], row["source_file"]
        if route_key in ids:
            route_lookup[route_key].append(row)
    def edge_key(row: dict, hop: str) -> tuple:
        return tuple(row[k] for k in ("observation_id", "source_file", "event_time", "prefix",
                                     "peer_asn", "collector", "origin_asn", "path_sequence_id")) + (
            row[hop], row["asn_low"], row["asn_high"])
    available: dict[tuple, list] = defaultdict(list)
    for row in iter_rows(edges):
        if (row["observation_id"], row["source_file"]) in ids:
            available[edge_key(row, "hop_index")].append(row)
    recovered = []
    ip_remaining: dict[tuple, Counter] = {}
    ambiguous_groups = set()
    groups: dict[tuple, list] = defaultdict(list)
    for row in evidence:
        a, hop = row["as_path"], row["candidate_hop"]
        normalized = normalize_as_path(" ".join(map(str, a)), filters)
        _require(normalized.accepted and list(normalized.normalized_path) == a,
                 "Evidence violates normalized ASN policy")
        _require(0 <= hop < len(a) - 1, "Invalid candidate hop")
        matches = [r for r in route_lookup[row["observation_id"], row["source_file"]]
                   if all(r[k] == row[k] for k in ("event_time", "prefix", "peer_asn", "collector",
                                                   "origin_asn", "as_path", "path_sequence_id"))]
        _require(bool(matches), "Missing detailed update route")
        ips = {r["peer_ip"] for r in matches}
        recovery_key = edge_key(row, "candidate_hop") + (tuple(a),)
        if recovery_key not in ip_remaining:
            ip_remaining[recovery_key] = Counter(r["peer_ip"] for r in matches)
            retained_count = sum(edge_key(e, "candidate_hop") == edge_key(row, "candidate_hop")
                                 and e["as_path"] == a for e in evidence)
            _require(retained_count == len(matches), "Source/evidence peer-IP multiplicity mismatch")
        if len(ips) > 1:
            ambiguous_groups.add(row["observation_id"])
        # Identical evidence rows have no IP identity. Recover the exact source
        # multiset, never an arbitrary single IP or a Cartesian route join.
        remaining = ip_remaining[recovery_key]
        peer_ip = next((ip for ip, count in remaining.items() if count > 0), None)
        _require(any(count > 0 for count in remaining.values()), "Peer-IP multiset exhausted")
        remaining[peer_ip] -= 1
        edge_matches = available[edge_key(row, "candidate_hop")]
        _require(bool(edge_matches), "Evidence multiplicity exceeds detailed edges")
        edge = edge_matches.pop()
        _require([edge["left_asn"], edge["right_asn"]] == a[hop:hop + 2]
                 and sorted(a[hop:hop + 2]) == [row["asn_low"], row["asn_high"]]
                 and row["candidate_at_origin"] == (hop == len(a) - 2)
                 and edge["is_origin_adjacent"] == row["candidate_at_origin"]
                 and row["origin_asn"] == a[-1], "Directed adjacency/origin mismatch")
        _require(row["source_file"].startswith("updates."), "Non-update evidence")
        result = {field.name: row[field.name] for field in EVIDENCE
                  if field.name not in {"left_asn", "right_asn", "peer_ip"}}
        result.update(left_asn=edge["left_asn"], right_asn=edge["right_asn"], peer_ip=peer_ip)
        if recurrence_30m:
            stamp = row["event_time"]
            result["five_minute_interval"] = stamp.replace(minute=(stamp.minute // 5) * 5,
                                                          second=0, microsecond=0)
        recovered.append(result)
        groups[row["asn_low"], row["asn_high"]].append(row)
    new_rows = []
    for candidate in candidates:
        support = groups[candidate["asn_low"], candidate["asn_high"]]
        _require(bool(support), "Candidate missing evidence")
        recomputed = dict(first_seen=min(r["event_time"] for r in support),
                          last_seen=max(r["event_time"] for r in support), observation_count=len(support),
                          unique_path_count=len({r["path_sequence_id"] for r in support}),
                          unique_prefix_count=len({r["prefix"] for r in support}),
                          unique_peer_count=len({r["peer_asn"] for r in support if r["peer_asn"] is not None}),
                          origin_adjacent_count=sum(r["candidate_at_origin"] for r in support),
                          seen_low_to_high=any(r["as_path"][r["candidate_hop"]] == r["asn_low"] for r in support),
                          seen_high_to_low=any(r["as_path"][r["candidate_hop"]] == r["asn_high"] for r in support))
        _require(all(candidate[k] == v for k, v in recomputed.items()), "Evidence support aggregate mismatch")
        new_rows.append(dict(asn_low=candidate["asn_low"], asn_high=candidate["asn_high"], **recomputed,
            known_in_caida=False, known_in_rib=False, caida_snapshot_date=candidate["baseline_snapshot"],
            rib_snapshot_date=rib_date, caida_baseline_sha256=handoff["baseline_sha256"],
            rib_source_sha256=rib_manifest["source_sha256"],
            rib_config_schema_fingerprint=rib_manifest["config_schema_fingerprint"],
            known_topology_sha256=handoff["topology_sha256"], recurrence_status="not_evaluated",
            classification_status="not_evaluated"))
        if recurrence_30m:
            filenames = {r["source_file"] for r in support}
            intervals = set()
            for filename in filenames:
                _require(bool(re.fullmatch(r"updates\.20240415\.00(00|05|10|15|20|25)\.gz", filename)),
                         "Recurrence export accepts only the six requested intervals")
            for row in support:
                stamp = row["event_time"]
                _require(stamp.date() == rib_date and stamp.hour == 0 and stamp.minute < 30,
                         "Evidence outside requested 30-minute window")
                intervals.add(stamp.minute // 5)
            new_rows[-1].update(unique_source_file_count=len(filenames),
                                distinct_five_minute_intervals=len(intervals),
                                distinct_interval_count=len(intervals),
                                recurrence_status="one_interval" if len(intervals) == 1 else "repeated_within_30m")
    names = {"dfoh_new_edges": RECURRENT_EDGES if recurrence_30m else NEW_EDGES,
             "dfoh_new_edge_evidence": RECURRENT_EVIDENCE if recurrence_30m else EVIDENCE}
    for name in [*names, "dfoh_export_manifest"]:
        _require(not (output_directory / (name + (".json" if name.endswith("manifest") else ".parquet"))).exists(),
                 "Export already exists; refusing overwrite")
    duplicates = Counter(json.dumps(r, sort_keys=True, default=str) for r in evidence)
    outputs = {}
    for name, rows in (("dfoh_new_edges", new_rows), ("dfoh_new_edge_evidence", recovered)):
        path = output_directory / f"{name}.parquet"
        write_rows(path, rows, names[name])
        outputs[name] = dict(path=str(path.resolve()), rows=validate_parquet(path, names[name]),
                            size_bytes=path.stat().st_size, sha256=sha256_file(path),
                            schema=str(names[name]))
    manifest = dict(status="COMPLETE", created_at=utc_now(), outputs=outputs, readiness=READINESS,
                    normalization_filters=filters.model_dump(mode="json"),
                    input_hashes={key: sha256_file(path) for key, (path, _) in files.items()},
                    input_paths={key: str(path.resolve()) for key, (path, _) in files.items()},
                    source_manifest=str(manifest_path.resolve()),
                    checkpoint_path=str(checkpoint.resolve()),
                    input_manifest_sha256=sha256_file(manifest_path), checkpoint_sha256=sha256_file(checkpoint),
                    retained_evidence_rows=len(recovered), duplicate_evidence_rows=sum(n - 1 for n in duplicates.values()),
                    duplicate_groups=sum(n > 1 for n in duplicates.values()),
                    peer_ip_recovered=sum(r["peer_ip"] is not None for r in recovered),
                    directed_endpoints_recovered=len(recovered), validation="PASS")
    manifest["peer_ip_recovery"] = {
        "mode": "exact source-route multiset per candidate hop",
        "multi_ip_observation_ids": len(ambiguous_groups),
        "individual_identical_row_identity": "not_distinguishable_in_canonical_evidence",
        "export_exact_duplicate_rows": sum(n - 1 for n in Counter(
            json.dumps(r, sort_keys=True, default=str) for r in recovered).values()),
    }
    if recurrence_30m:
        manifest["readiness"] = {**READINESS, "NOT_EVALUATED": ["classification", "recurrence beyond 30 minutes"]}
        manifest["recurrence_scope"] = "2024-04-15T00:00:00Z/2024-04-15T00:30:00Z"
    write_json(output_directory / "dfoh_export_manifest.json", manifest)
    return manifest