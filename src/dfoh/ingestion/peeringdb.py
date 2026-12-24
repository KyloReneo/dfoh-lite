"""Historical CAIDA PeeringDB endpoint streaming; no candidate enrichment."""

import math
import time
from collections import Counter
from datetime import UTC, date, datetime
from pathlib import Path

import ijson
import psutil

from dfoh.constants import MAX_ASN
from dfoh.exceptions import PipelineError
from dfoh.ingestion.downloader import existing_valid
from dfoh.ingestion.manifest import read_json, sha256_file, utc_now, write_json
from dfoh.preprocessing.aspath import is_private_asn, is_reserved_asn
from dfoh.preprocessing.candidates import require_disk
from dfoh.preprocessing.schemas import schema, validate_parquet, write_rows

SCHEMAS = {
    "networks": schema("peeringdb_network_id:u64 asn:u32 name?:s country?:s policy_general?:s status?:s"),
    "network_ix": schema("membership_id:u64 peeringdb_network_id:u64 asn:u32 ix_id:u64 ixlan_id?:u64 operational?:b status?:s"),
    "network_facility": schema("membership_id:u64 peeringdb_network_id:u64 asn:u32 facility_id:u64 local_asn?:u32 status?:s"),
    "exchanges": schema("ix_id:u64 name?:s country?:s city?:s"),
    "facilities": schema("facility_id:u64 name?:s country?:s city?:s"),
}


def ingest_peeringdb(source: Path, output: Path, *, snapshot: date = date(2024, 4, 15),
                     before: datetime | None = None) -> dict:
    started = time.monotonic()
    if source.name != snapshot.strftime("peeringdb_2_dump_%Y_%m_%d.json") or output.exists():
        raise PipelineError("Require exact inspected snapshot and a fresh output directory")
    raw = read_json(source.parent / "manifest.json")
    if not existing_valid(source, raw.get("files", {}).get(source.name, {})):
        raise PipelineError("Raw PeeringDB checksum mismatch")
    require_disk(source.parent)
    counts: Counter = Counter()
    nulls: Counter = Counter()
    keys: dict[str, list[str]] = {}
    generated = {}
    with source.open("rb") as handle:
        for prefix, event, value in ijson.parse(handle):
            if prefix == "" and event == "map_key":
                keys[value] = []
            if prefix.endswith(".meta.generated") and event == "number":
                generated[prefix.split(".")[0]] = float(value)
    required = {"net", "netixlan", "netfac", "ix", "ixlan", "fac"}
    if not required.issubset(keys) or not required.issubset(generated):
        raise PipelineError("Missing required endpoints/generation timestamps")
    if before is not None:
        cutoff = datetime(2024, 4, 15, tzinfo=UTC)
        if before.tzinfo is None or before != cutoff or snapshot > cutoff.date() or any(
                not math.isfinite(t) or datetime.fromtimestamp(t, UTC) >= cutoff for t in generated.values()):
            raise PipelineError("PeeringDB snapshot is not strictly pre-observation")
    def items(endpoint):
        with source.open("rb") as handle:
            for row in ijson.items(handle, endpoint + ".data.item"):
                if not keys[endpoint]:
                    keys[endpoint] = list(row)
                yield row
    def number(value):
        return type(value) is int and 0 <= value <= 2**64 - 1
    def asn(value, role):
        if type(value) is not int or not 0 <= value <= MAX_ASN:
            counts[role + "_invalid_asn"] += 1
            return None
        if is_private_asn(value) or is_reserved_asn(value):
            counts[role + "_nonpublic_asn"] += 1
            return None
        return value
    networks = {}
    ixids: set[int] = set()
    facids: set[int] = set()
    lans: dict[int, int] = {}
    outputs = {}
    def publish(name, rows):
        path = output / f"peeringdb_{name}.parquet"
        count = write_rows(path, rows, SCHEMAS[name], 1000)
        if validate_parquet(path, SCHEMAS[name], 1000) != count:
            raise PipelineError("Parquet count mismatch")
        outputs[name] = dict(path=path.name, rows=count, size_bytes=path.stat().st_size,
                             sha256=sha256_file(path), schema=str(SCHEMAS[name]), schema_version="2.0.0")
    def entities(endpoint, field, seen):
        for r in items(endpoint):
            require_disk(source.parent, 1024**2)
            if not number(r.get("id")):
                counts[endpoint + "_malformed"] += 1
                continue
            if r["id"] in seen:
                counts[endpoint + "_duplicates"] += 1
                continue
            seen.add(r["id"])
            for col in ("country", "city"):
                nulls[endpoint + "_" + col] += r.get(col) is None
            yield {field: r["id"], **{k: r.get(k) for k in ("name", "country", "city")}}
    publish("exchanges", entities("ix", "ix_id", ixids))
    publish("facilities", entities("fac", "facility_id", facids))
    for r in items("ixlan"):
        if number(r.get("id")) and number(r.get("ix_id")):
            if r["id"] in lans:
                counts["ixlan_duplicates"] += 1
            lans[r["id"]] = r["ix_id"]
    def network_rows():
        for r in items("net"):
            value = asn(r.get("asn"), "network")
            if value is None or not number(r.get("id")):
                counts["network_rejected"] += 1
                continue
            if r["id"] in networks:
                counts["network_duplicates"] += 1
                continue
            networks[r["id"]] = value
            nulls["network_country"] += r.get("country") is None
            yield dict(peeringdb_network_id=r["id"], asn=value,
                       **{k: r.get(k) for k in ("name", "country", "policy_general", "status")})
    publish("networks", network_rows())
    def memberships(endpoint):
        seen = set()
        for r in items(endpoint):
            require_disk(source.parent, 1024**2)
            if not number(r.get("id")) or not number(r.get("net_id")):
                counts[endpoint + "_malformed"] += 1
                continue
            if r["id"] in seen:
                counts[endpoint + "_duplicates"] += 1
                continue
            seen.add(r["id"])
            network_asn = networks.get(r["net_id"])
            value = asn(r.get("asn") if endpoint == "netixlan" else r.get("local_asn"), endpoint)
            if value is None:
                continue
            if network_asn is None:
                counts[endpoint + "_orphan_network"] += 1
            elif value != network_asn:
                counts[endpoint + "_asn_network_mismatch"] += 1
            common = dict(membership_id=r["id"], peeringdb_network_id=r["net_id"], asn=value, status=r.get("status"))
            if endpoint == "netixlan":
                ix, lan = r.get("ix_id"), r.get("ixlan_id")
                if not number(ix) or (lan is not None and not number(lan)):
                    counts[endpoint + "_malformed"] += 1
                    continue
                counts["netixlan_orphan_ix"] += ix not in ixids
                counts["netixlan_orphan_ixlan"] += lan not in lans
                counts["netixlan_ixlan_mismatch"] += lan in lans and lans[lan] != ix
                yield dict(common, ix_id=ix, ixlan_id=lan, operational=r.get("operational"))
            else:
                fac = r.get("fac_id")
                if not number(fac):
                    counts[endpoint + "_malformed"] += 1
                    continue
                counts["netfac_orphan_facility"] += fac not in facids
                yield dict(common, facility_id=fac, local_asn=value)
    publish("network_ix", memberships("netixlan"))
    publish("network_facility", memberships("netfac"))
    quality = dict(status="COMPLETE", actual_endpoint_keys=keys, generation_timestamps=generated,
                   counts=dict(counts), null_locations=dict(nulls), unique_network_asns=len(set(networks.values())),
                   logical_keys={k: "membership_id" if k.startswith("network_") else "peeringdb_network_id" if k == "networks" else "ix_id" if k == "exchanges" else "facility_id" for k in SCHEMAS},
                   location_policy="Missing network country retained null; never inferred from org/name",
                   orphan_policy="Public-ASN memberships retained with exact source IDs; orphans reported",
                   temporal_warning=("Strictly before observation cutoff" if before is not None else
                                     "Snapshot generation may be later than BGP observations; no cutoff enforced"),
                   eligibility_cutoff=before.isoformat() if before else None,
                   latest_generation_utc=datetime.fromtimestamp(max(generated.values()), UTC).isoformat(),
                   elapsed_seconds=time.monotonic()-started,
                   peak_rss_bytes=getattr(psutil.Process().memory_info(), "peak_wset", None),
                   temporary_decoded_json_bytes=0)
    write_json(output / "quality_report.json", quality)
    manifest = dict(status="COMPLETE", created_at=utc_now(), snapshot_date=str(snapshot),
                    eligibility_cutoff=quality["eligibility_cutoff"], latest_generation_utc=quality["latest_generation_utc"],
                    source=raw, outputs=outputs, quality_report_sha256=sha256_file(output / "quality_report.json"))
    write_json(output / "dataset_manifest.json", manifest)
    return dict(manifest=manifest, quality=quality)