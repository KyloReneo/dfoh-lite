"""Leakage-safe, separate PeeringDB presence export and sensitivity audit."""

import json
from collections import Counter, defaultdict
from datetime import UTC, date, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from dfoh.exceptions import PipelineError
from dfoh.ingestion.manifest import read_json, sha256_file, utc_now, write_json
from dfoh.ingestion.peeringdb import SCHEMAS
from dfoh.preprocessing.candidates import require_disk
from dfoh.preprocessing.schemas import atomic_writer, iter_rows, validate_parquet

CUTOFF = datetime(2024, 4, 15, tzinfo=UTC)


def load_presence(directory: Path, *, safe: bool = True) -> dict:
    manifest = read_json(directory / "dataset_manifest.json")
    quality = read_json(directory / "quality_report.json")
    if manifest.get("status") != "COMPLETE":
        raise PipelineError("PeeringDB publication incomplete")
    if safe:
        try:
            generated = datetime.fromisoformat(manifest["latest_generation_utc"])
            valid = (manifest["snapshot_date"] == "2024-04-13" and generated.tzinfo is not None
                     and generated < CUTOFF and datetime.fromisoformat(manifest["eligibility_cutoff"]) == CUTOFF
                     and all(datetime.fromtimestamp(t, UTC) < CUTOFF for t in quality["generation_timestamps"].values()))
        except (KeyError, TypeError, ValueError):
            valid = False
        if not valid:
            raise PipelineError("Only eligible April 13 pre-observation data may enrich exports")
    if sha256_file(directory / "quality_report.json") != manifest["quality_report_sha256"]:
        raise PipelineError("PeeringDB quality checksum mismatch")
    tables = {}
    for key, expected in SCHEMAS.items():
        entry = manifest["outputs"][key]
        path = directory / entry["path"]
        if path.resolve().parent != directory.resolve() or sha256_file(path) != entry["sha256"]:
            raise PipelineError("PeeringDB file checksum/path mismatch")
        if validate_parquet(path, expected) != entry["rows"] or path.stat().st_size != entry["size_bytes"]:
            raise PipelineError("PeeringDB rows/size mismatch")
        tables[key] = list(iter_rows(path))
    networks = {}
    for row in tables["networks"]:
        if row["asn"] in networks:
            raise PipelineError("Ambiguous multiple PeeringDB network rows for ASN")
        networks[row["asn"]] = row
    ix: dict = {}
    fac: dict = {}
    for key, dest, id_field in (("exchanges", ix, "ix_id"), ("facilities", fac, "facility_id")):
        for row in tables[key]:
            if row[id_field] in dest:
                raise PipelineError("Duplicate PeeringDB location ID")
            dest[row[id_field]] = row
    memberships: dict = {"ix": defaultdict(set), "facility": defaultdict(set)}
    orphan: Counter = Counter()
    for key, role, id_field, entities in (("network_ix", "ix", "ix_id", ix),
                                         ("network_facility", "facility", "facility_id", fac)):
        for row in tables[key]:
            network = networks.get(row["asn"])
            if network is None or row["peeringdb_network_id"] != network["peeringdb_network_id"]:
                orphan[role + "_network"] += 1
                continue
            if row[id_field] not in entities:
                orphan[role + "_location"] += 1
                continue
            memberships[role][row["asn"]].add(row[id_field])
    return dict(manifest=manifest, networks=networks, ix=ix, facility=fac,
                memberships=memberships, skipped_orphans=dict(orphan))


def normalized(value):
    return value.strip().casefold() if isinstance(value, str) and value.strip() else None


def describe_asn(data: dict, asn: int) -> dict:
    network = data["networks"].get(asn)
    result = {"in_peeringdb": network is not None,
              "policy_general": network.get("policy_general") if network else None}
    for role in ("ix", "facility"):
        ids = data["memberships"][role].get(asn, set()) if network else set()
        result[role + "_ids"] = sorted(ids)
        for attr in ("country", "city"):
            result[role + "_" + attr] = sorted({v for i in ids if (v := normalized(data[role][i].get(attr))) is not None})
    return result


def pair_features(data: dict, low: int, high: int) -> dict:
    a, b = describe_asn(data, low), describe_asn(data, high)
    both = a["in_peeringdb"] and b["in_peeringdb"]
    result: dict[str, object] = dict(asn_low_in_peeringdb=a["in_peeringdb"], asn_high_in_peeringdb=b["in_peeringdb"],
                  asn_low_policy_general=a["policy_general"], asn_high_policy_general=b["policy_general"],
                  peeringdb_coverage_status="both_found" if both else "one_missing" if a["in_peeringdb"] or b["in_peeringdb"] else "both_missing")
    for role in ("ix", "facility"):
        ids = sorted(set(a[role + "_ids"]) & set(b[role + "_ids"]))
        if any(i > 2**32 - 1 for i in ids):
            raise PipelineError("Shared source ID exceeds requested uint32 list type")
        result[f"shared_{role}_ids"] = ids
        result[f"shared_{role}_count"] = len(ids) if both else None
        for attr in ("country", "city"):
            sa, sb = set(a[f"{role}_{attr}"]), set(b[f"{role}_{attr}"])
            shared = len(sa & sb)
            # Missing endpoint/location metadata is unknown, not false or zero.
            result[f"shared_{role}_{attr}_count"] = shared if both and sa and sb else None
            result[f"same_{role}_{attr}"] = bool(shared) if both and sa and sb else None
    return result


def candidate_fields() -> list[pa.Field]:
    fields = [pa.field(f"asn_{side}_in_peeringdb", pa.bool_(), False) for side in ("low", "high")]
    fields += [pa.field(f"asn_{side}_policy_general", pa.string()) for side in ("low", "high")]
    for role in ("ix", "facility"):
        fields += [pa.field(f"shared_{role}_count", pa.uint32()),
                   pa.field(f"shared_{role}_ids", pa.list_(pa.uint32()), False)]
        for attr in ("country", "city"):
            fields += [pa.field(f"shared_{role}_{attr}_count", pa.uint32()),
                       pa.field(f"same_{role}_{attr}", pa.bool_())]
    return fields + [pa.field("peeringdb_coverage_status", pa.string(), False),
                     pa.field("peeringdb_snapshot_filename_date", pa.date32(), False),
                     pa.field("peeringdb_generation_max_timestamp", pa.timestamp("us", tz="UTC"), False),
                     pa.field("peeringdb_source_sha256", pa.string(), False)]


def evidence_features(data: dict, row: dict) -> dict:
    result: dict = {}
    for role, field in (("peer", "peer_asn"), ("origin", "origin_asn"), ("left", "left_asn"), ("right", "right_asn")):
        network = data["networks"].get(row[field])
        flag = role + "_asn_in_peeringdb" if role in {"left", "right"} else role + "_in_peeringdb"
        result[flag] = network is not None
        result[role + "_policy_general"] = network.get("policy_general") if network else None
    pair = pair_features(data, row["left_asn"], row["right_asn"])
    result.update(left_right_shared_ix_count=pair["shared_ix_count"],
                  left_right_shared_facility_count=pair["shared_facility_count"],
                  as_path_in_peeringdb=[asn in data["networks"] for asn in row["as_path"]])
    return result


def enrich_peeringdb(export: Path, pdb: Path, later_pdb: Path, output: Path,
                      *, expected: tuple[int, int] = (187, 6730)) -> dict:
    if output.exists():
        raise PipelineError("Enrichment already exists; refusing overwrite")
    require_disk(export, 64 * 1024**2)
    data, later = load_presence(pdb), load_presence(later_pdb, safe=False)
    if not (pdb / "preobservation_audit.md").exists():
        raise PipelineError("Pre-observation audit missing")
    em = read_json(export / "dfoh_export_manifest.json")
    if em.get("status") != "COMPLETE":
        raise PipelineError("DFOH input export incomplete")
    outputs, original_duplicates, nulls = {}, {}, {}
    coverage: Counter = Counter()
    missing: Counter = Counter()
    pair_rows, evidence_rows = [], []
    changed_pairs, changed_presence = [], []
    relevant_asns = set()
    source_meta = next(iter(data["manifest"]["source"]["files"].values()))
    for index, key in enumerate(("dfoh_new_edges", "dfoh_new_edge_evidence")):
        source = export / f"{key}.parquet"
        entry = em["outputs"][key]
        if sha256_file(source) != entry["sha256"] or pq.ParquetFile(source).metadata.num_rows != expected[index]:
            raise PipelineError("DFOH source checksum/count mismatch")
        base_schema = pq.ParquetFile(source).schema_arrow
        if index == 0:
            additions = candidate_fields()
        else:
            additions = [pa.field(n, pa.bool_(), False) for n in ("peer_in_peeringdb", "origin_in_peeringdb", "left_asn_in_peeringdb", "right_asn_in_peeringdb")]
            additions += [pa.field(n + "_policy_general", pa.string()) for n in ("peer", "origin", "left", "right")]
            additions += [pa.field("left_right_shared_ix_count", pa.uint32()),
                          pa.field("left_right_shared_facility_count", pa.uint32()),
                          pa.field("as_path_in_peeringdb", pa.list_(pa.bool_()), False)]
        expected_schema = pa.schema(list(base_schema) + additions, metadata=base_schema.metadata)
        target = output / f"{key}_peeringdb.parquet"
        before: Counter = Counter()
        after: Counter = Counter()
        n = 0
        with atomic_writer(target, expected_schema, 1000) as writer:
            for batch in pq.ParquetFile(source).iter_batches(batch_size=1000):
                require_disk(export, max(16 * 1024**2, batch.nbytes * 4))
                rows = batch.to_pylist()
                for row in rows:
                    before[json.dumps(row, sort_keys=True, default=str)] += 1
                    if index == 0:
                        features = pair_features(data, row["asn_low"], row["asn_high"])
                        old_features = pair_features(later, row["asn_low"], row["asn_high"])
                        if features != old_features:
                            changed_pairs.append(dict(asn_low=row["asn_low"], asn_high=row["asn_high"],
                                changes={k: {"preobservation": v, "april15": old_features[k]} for k, v in features.items() if v != old_features[k]}))
                        features.update(peeringdb_snapshot_filename_date=date(2024, 4, 13),
                            peeringdb_generation_max_timestamp=datetime.fromisoformat(data["manifest"]["latest_generation_utc"]),
                            peeringdb_source_sha256=source_meta["sha256"])
                        pair_rows.append(features)
                        roles = [("candidate_endpoint", row["asn_low"]), ("candidate_endpoint", row["asn_high"])]
                    else:
                        features = evidence_features(data, row)
                        later_features = evidence_features(later, row)
                        presence_keys = [k for k in features if k.endswith("in_peeringdb")]
                        if any(features[k] != later_features[k] for k in presence_keys):
                            changed_presence.append(dict(row_index=n, observation_id=row["observation_id"], source_file=row["source_file"],
                                changes={k: {"preobservation": features[k], "april15": later_features[k]} for k in presence_keys if features[k] != later_features[k]}))
                        if len(features["as_path_in_peeringdb"]) != len(row["as_path"]):
                            raise PipelineError("Misaligned path presence")
                        evidence_rows.append(features)
                        roles = [(role, row[field]) for role, field in (("peer", "peer_asn"), ("origin", "origin_asn"), ("left", "left_asn"), ("right", "right_asn"))]
                        roles += [("path_asn", asn) for asn in row["as_path"]]
                    for role, asn in roles:
                        relevant_asns.add(asn)
                        coverage[role + "_total"] += 1
                        coverage[role + "_found"] += asn in data["networks"]
                        if asn is not None and asn not in data["networks"]:
                            missing[asn] += 1
                    row.update(features)
                    after[json.dumps({f.name: row[f.name] for f in base_schema}, sort_keys=True, default=str)] += 1
                    n += 1
                writer.write_table(pa.Table.from_pylist(rows, schema=expected_schema))
        if before != after or validate_parquet(target, expected_schema) != expected[index]:
            raise PipelineError("Original row multiset changed")
        original_duplicates[key] = dict(excess_rows=sum(v - 1 for v in before.values()), groups=sum(v > 1 for v in before.values()))
        nulls[key] = {f.name: sum(r[f.name] is None for r in iter_rows(target)) for f in additions}
        outputs[key + "_peeringdb"] = dict(path=target.name, rows=n, size_bytes=target.stat().st_size,
                                             sha256=sha256_file(target), schema=str(expected_schema), schema_version="2.0.0")
    affected = {}
    for asn in sorted(a for a in relevant_asns | {6461, 20473} if a is not None):
        a, b = describe_asn(data, asn), describe_asn(later, asn)
        changes = {k: {"preobservation": v, "april15": b[k]} for k, v in a.items() if v != b[k]}
        if changes:
            affected[str(asn)] = changes
    sensitivity = dict(candidate_pairs=changed_pairs, candidate_pair_count=len(changed_pairs),
                       evidence_presence_rows=changed_presence, evidence_presence_row_count=len(changed_presence),
                       affected_asn_attributes=affected,
                       explicit_requested_asns={str(a): dict(preobservation=describe_asn(data, a), april15=describe_asn(later, a)) for a in (6461, 20473)},
                       scope="Comparison only; April 15 data never used for canonical enrichment")
    write_json(output / "peeringdb_sensitivity.json", sensitivity)
    summary = dict(status="COMPLETE", created_at=utc_now(), outputs=outputs, coverage=dict(coverage),
                   candidate_coverage=dict(Counter(r["peeringdb_coverage_status"] for r in pair_rows)),
                   shared_distributions={role: dict(Counter(str(r[f'shared_{role}_count']) for r in pair_rows)) for role in ("ix", "facility")},
                   same_location_counts={k: sum(r[k] is True for r in pair_rows) for k in ("same_ix_country", "same_ix_city", "same_facility_country", "same_facility_city")},
                   missing_asns=dict(missing), original_duplicates=original_duplicates, added_nulls=nulls,
                   preobservation_manifest_sha256=sha256_file(pdb / "dataset_manifest.json"),
                   input_export_manifest_sha256=sha256_file(export / "dfoh_export_manifest.json"),
                   source_sha256=source_meta["sha256"], snapshot_filename_date="2024-04-13",
                   generation_max_timestamp=data["manifest"]["latest_generation_utc"],
                   sensitivity_sha256=sha256_file(output / "peeringdb_sensitivity.json"),
                   membership_policy="All retained source membership statuses; exact IDs, deduplicated sets; dangling references excluded/reported",
                   null_policy="Absent network -> null counts/policy; explicit presence false and shared IDs empty. Unknown geography -> null count/boolean; known empty memberships -> shared-ID count zero.",
                   validation="PASS: hashes, strict temporal gate, row multisets, duplicate preservation, list alignment")
    write_json(output / "peeringdb_enrichment_manifest.json", summary)
    return summary