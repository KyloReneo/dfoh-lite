"""CAIDA serial-1 ppdc membership lists reduced to policy-filtered counts."""

import bz2
import math
from collections import Counter
from datetime import date
from pathlib import Path

import pyarrow.parquet as pq

from dfoh.constants import MAX_ASN
from dfoh.exceptions import PipelineError
from dfoh.ingestion.downloader import existing_valid
from dfoh.ingestion.manifest import read_json, sha256_file, utc_now, write_json
from dfoh.preprocessing.aspath import is_private_asn, is_reserved_asn
from dfoh.preprocessing.schemas import schema, validate_parquet, write_rows

CUSTOMER_CONES = schema(
    "snapshot_date:d asn:u32 customer_cone_size:u64 source:s source_file:s source_sha256:s"
)
MAX_LINE_BYTES = 8 * 1024**2
MAX_PROVIDERS = 1_000_000


def ingest_customer_cones(source: Path, output: Path, snapshot: date = date(2024, 4, 1),
                          update_date: date = date(2024, 4, 15)) -> dict:
    """Bounded line streaming; first valid provider row wins, duplicates are reported."""
    if snapshot != date(2024, 4, 1) or snapshot >= update_date:
        raise PipelineError("Require snapshot 2024-04-01 preceding updates")
    if source.name != "20240401.ppdc-ases.txt.bz2":
        raise PipelineError("Unexpected customer-cone source filename")
    raw = read_json(source.parent / "manifest.json").get("files", {}).get(source.name, {})
    if not existing_valid(source, raw, raw.get("original_url")):
        raise PipelineError("Customer-cone source fails raw manifest/compression validation")
    names = ["customer_cones.parquet", "dataset_manifest.json", "quality_report.json"]
    if any((output / name).exists() for name in names):
        raise PipelineError("Customer-cone publication exists; refusing overwrite")
    digest = sha256_file(source)
    counts: Counter = Counter()
    sizes: Counter = Counter()
    seen: set[int] = set()
    headers: list[str] = []
    declared = None

    def valid(token: bytes, scope: str) -> int | None:
        if not token.isdigit() or len(token) > 10:
            counts[scope + "_invalid"] += 1
            return None
        asn = int(token)
        if asn > MAX_ASN:
            counts[scope + "_invalid"] += 1
            return None
        if is_private_asn(asn):
            counts[scope + "_private"] += 1
            return None
        if is_reserved_asn(asn):
            counts[scope + "_reserved"] += 1
            return None
        return asn

    def rows():
        nonlocal declared
        with bz2.open(source, "rb") as handle:
            while True:
                line = handle.readline(MAX_LINE_BYTES + 1)
                if not line:
                    break
                if len(line) > MAX_LINE_BYTES:
                    raise PipelineError("Customer-cone row exceeds bounded parser limit")
                counts["lines"] += 1
                line = line.strip()
                if not line:
                    counts["blank_lines"] += 1
                    continue
                if line.startswith(b"#"):
                    text = line.decode("ascii")
                    if len(headers) < 100:
                        headers.append(text)
                    if line.startswith(b"# total size:"):
                        declared = int(line.split(b":", 1)[1])
                    continue
                if declared is None or not any(h.startswith("# inferred clique:") for h in headers):
                    raise PipelineError("Unrecognized ppdc header; refusing to infer format")
                counts["data_rows"] += 1
                tokens = line.split()
                provider = valid(tokens[0], "provider")
                if provider is None:
                    counts["rejected_provider_rows"] += 1
                    continue
                if provider in seen:
                    counts["duplicate_provider_rows"] += 1
                    continue
                if len(seen) >= MAX_PROVIDERS:
                    raise PipelineError("Provider-key bound exceeded")
                seen.add(provider)
                members: set[int] = set()
                malformed = False
                if len(tokens) == 1:
                    counts["missing_member_lists"] += 1
                for token in tokens[1:]:
                    member = valid(token, "member")
                    if member is None:
                        malformed |= not token.isdigit() or (token.isdigit() and int(token) > MAX_ASN)
                        continue
                    if member in members:
                        counts["duplicate_members"] += 1
                    else:
                        members.add(member)
                counts["malformed_rows"] += malformed
                counts["self_memberships_retained"] += provider in members
                counts["empty_valid_cones"] += not members
                sizes[len(members)] += 1
                yield dict(snapshot_date=snapshot, asn=provider, customer_cone_size=len(members),
                           source="CAIDA serial-1 ppdc customer-cone ASN lists", source_file=source.name,
                           source_sha256=digest)

    path = output / "customer_cones.parquet"
    count = write_rows(path, rows(), CUSTOMER_CONES, 10000)
    if declared is None or counts["data_rows"] != declared:
        raise PipelineError("Header total size does not match source rows; publication withheld")
    if validate_parquet(path, CUSTOMER_CONES) != count or count != len(seen):
        raise PipelineError("Customer-cone output validation failed")
    keys = set()
    for batch in pq.ParquetFile(path).iter_batches(batch_size=10000):
        for row in batch.to_pylist():
            if row["asn"] in keys or row["customer_cone_size"] < 0:
                raise PipelineError("Duplicate/invalid customer-cone output")
            keys.add(row["asn"])

    def quantile(q: float) -> int:
        rank = max(1, math.ceil(q * count))
        cumulative = 0
        for size, number in sorted(sizes.items()):
            cumulative += number
            if cumulative >= rank:
                return size
        return 0

    quality = dict(status="COMPLETE", counts=dict(counts), parsed_asn_count=count,
                   declared_source_rows=declared, missing_provider_rows=declared - count,
                   header=headers, format="provider ASN followed by whitespace-separated cone ASNs",
                   counting_convention="unique valid listed members; listed provider self-membership retained",
                   missing_asns_not_listed="not imputed; no universal ASN roster assumed",
                   cone_sizes=dict(minimum=min(sizes, default=0), median=quantile(0.5),
                                   p95=quantile(0.95), maximum=max(sizes, default=0)),
                   validation="PASS")
    write_json(output / "quality_report.json", quality)
    manifest = dict(status="COMPLETE", created_at=utc_now(), snapshot_date=str(snapshot),
                    source=dict(path=str(source.resolve()), url=raw["original_url"],
                                size_bytes=source.stat().st_size, sha256=digest),
                    outputs={"customer_cones": dict(path=path.name, rows=count, size_bytes=path.stat().st_size,
                                                    sha256=sha256_file(path), schema=str(CUSTOMER_CONES))},
                    quality_report_sha256=sha256_file(output / "quality_report.json"))
    write_json(output / "dataset_manifest.json", manifest)
    return dict(manifest=manifest, quality=quality)