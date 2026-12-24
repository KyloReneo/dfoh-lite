"""Separate, null-preserving customer-cone additions to a completed DFOH export."""

import json
from collections import Counter
from datetime import date
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from dfoh.exceptions import PipelineError
from dfoh.ingestion.customer_cones import CUSTOMER_CONES
from dfoh.ingestion.manifest import read_json, sha256_file, utc_now, write_json
from dfoh.preprocessing.schemas import atomic_writer, validate_parquet


def enrich_cones(export: Path, cones: Path, output: Path, *, expected: tuple[int, int] = (187, 6730)) -> dict:
    if output.exists():
        raise PipelineError("Enrichment directory already exists; refusing overwrite")
    em, cm = read_json(export / "dfoh_export_manifest.json"), read_json(cones / "dataset_manifest.json")
    if em.get("status") != "COMPLETE" or cm.get("status") != "COMPLETE" or cm["snapshot_date"] != "2024-04-01":
        raise PipelineError("Require completed export and 2024-04-01 cones")
    cp = cones / cm["outputs"]["customer_cones"]["path"]
    ce = cm["outputs"]["customer_cones"]
    if sha256_file(cp) != ce["sha256"] or validate_parquet(cp, CUSTOMER_CONES) != ce["rows"]:
        raise PipelineError("Customer-cone checksum/count mismatch")
    lookup = {}
    for batch in pq.ParquetFile(cp).iter_batches(batch_size=10000):
        for r in batch.to_pylist():
            if r["asn"] in lookup or r["snapshot_date"] != date(2024, 4, 1) or r["source_sha256"] != cm["source"]["sha256"]:
                raise PipelineError("Invalid cone identity/key")
            lookup[r["asn"]] = r["customer_cone_size"]
    coverage: Counter = Counter()
    missing: Counter = Counter()
    endpoint_sizes: list[int] = []

    def find(asn, role):
        value = lookup.get(asn)
        coverage[role + "_total"] += 1
        coverage[role + "_found"] += value is not None
        if value is None and asn is not None:
            missing[asn] += 1
        return value

    outputs = {}
    duplicate_stats = {}
    for index, key in enumerate(("dfoh_new_edges", "dfoh_new_edge_evidence")):
        source = export / f"{key}.parquet"
        entry = em["outputs"][key]
        if sha256_file(source) != entry["sha256"] or pq.ParquetFile(source).metadata.num_rows != expected[index]:
            raise PipelineError("Export checksum/count mismatch")
        original_schema = pq.ParquetFile(source).schema_arrow
        fields = []
        if index == 0:
            fields = [pa.field(n, pa.uint64()) for n in (
                "asn_low_customer_cone_size", "asn_high_customer_cone_size",
                "asn_low_effective_customer_cone_size", "asn_high_effective_customer_cone_size")]
            fields += [pa.field("customer_cone_size_ratio", pa.float64()),
                       pa.field("customer_cone_size_difference", pa.int64()),
                       pa.field("customer_cone_snapshot_date", pa.date32(), False),
                       pa.field("customer_cone_source_sha256", pa.string(), False),
                       pa.field("customer_cone_coverage_status", pa.string(), False)]
        else:
            fields = [pa.field(n + "_customer_cone_size", pa.uint64()) for n in ("peer", "origin", "left_asn", "right_asn")]
            fields += [pa.field("as_path_customer_cone_sizes", pa.list_(pa.uint32()), False),
                       pa.field("as_path_customer_cone_found", pa.list_(pa.bool_()), False)]
        schema = pa.schema(list(original_schema) + fields, metadata=original_schema.metadata)
        target = output / f"{key}_customer_cones.parquet"
        before: Counter = Counter()
        after: Counter = Counter()
        count = 0
        with atomic_writer(target, schema, 1000) as writer:
            for batch in pq.ParquetFile(source).iter_batches(batch_size=1000):
                rows = batch.to_pylist()
                for r in rows:
                    original = dict(r)
                    if index == 0:
                        if not date(2024, 4, 1) < r["first_seen"].date():
                            raise PipelineError("Cone snapshot does not precede observation")
                        low, high = find(r["asn_low"], "endpoint"), find(r["asn_high"], "endpoint")
                        endpoint_sizes.extend(v for v in (low, high) if v is not None)
                        le = max(low - 1, 0) if low is not None else None
                        he = max(high - 1, 0) if high is not None else None
                        r.update(asn_low_customer_cone_size=low, asn_high_customer_cone_size=high,
                                 asn_low_effective_customer_cone_size=le, asn_high_effective_customer_cone_size=he,
                                 customer_cone_size_ratio=max(le + 1, he + 1) / min(le + 1, he + 1) if le is not None and he is not None else None,
                                 customer_cone_size_difference=abs(le - he) if le is not None and he is not None else None,
                                 customer_cone_snapshot_date=date(2024, 4, 1), customer_cone_source_sha256=cm["source"]["sha256"],
                                 customer_cone_coverage_status="both_found" if low is not None and high is not None else "both_missing" if low is None and high is None else "one_missing")
                    else:
                        if not date(2024, 4, 1) < r["event_time"].date():
                            raise PipelineError("Invalid snapshot chronology")
                        for role, field in (("peer", "peer_asn"), ("origin", "origin_asn"), ("left_asn", "left_asn"), ("right_asn", "right_asn")):
                            r[role + "_customer_cone_size"] = find(r[field], role)
                        values = [find(asn, "path_asn") for asn in r["as_path"]]
                        if any(v is not None and v > 2**32 - 1 for v in values):
                            raise PipelineError("Cone size cannot fit aligned uint32 list")
                        r.update(as_path_customer_cone_sizes=values, as_path_customer_cone_found=[v is not None for v in values])
                    before[json.dumps(original, sort_keys=True, default=str)] += 1
                    after[json.dumps({f.name: r[f.name] for f in original_schema}, sort_keys=True, default=str)] += 1
                writer.write_table(pa.Table.from_pylist(rows, schema=schema))
                count += len(rows)
        if before != after or validate_parquet(target, schema) != expected[index]:
            raise PipelineError("Enrichment changed original row multiset")
        duplicate_stats[key] = dict(excess_rows=sum(n - 1 for n in before.values()), groups=sum(n > 1 for n in before.values()))
        outputs[key + "_customer_cones"] = dict(path=target.name, rows=count, size_bytes=target.stat().st_size,
                                                sha256=sha256_file(target), schema=str(schema), schema_version="2.0.0")
    endpoint_sizes.sort()
    manifest = dict(status="COMPLETE", created_at=utc_now(), outputs=outputs, coverage=dict(coverage),
                    missing_distinct_asns=len(missing), top_missing_asns=missing.most_common(10),
                    endpoint_sizes=dict(minimum=min(endpoint_sizes, default=None),
                                        median=endpoint_sizes[len(endpoint_sizes)//2] if endpoint_sizes else None,
                                        maximum=max(endpoint_sizes, default=None)),
                    duplicates=duplicate_stats, input_export_manifest_sha256=sha256_file(export / "dfoh_export_manifest.json"),
                    input_cone_manifest_sha256=sha256_file(cones / "dataset_manifest.json"),
                    cone_parquet_sha256=ce["sha256"], snapshot_date="2024-04-01",
                    difference_definition="absolute difference of effective cone sizes; null if either missing",
                    validation="PASS: original multisets, snapshot chronology, nulls, calculations, aligned lists")
    write_json(output / "customer_cone_enrichment_manifest.json", manifest)
    return manifest