"""Parse CAIDA inferred relationships with deterministic conflict rejection."""

import bz2
from datetime import date
from pathlib import Path

from dfoh.constants import MAX_ASN
from dfoh.exceptions import PipelineError
from dfoh.ingestion.manifest import sha256_file, write_json
from dfoh.preprocessing.schemas import BASELINE, CAIDA, write_rows


def parse_caida(
    source: Path, snapshot: date, relationships: Path, baseline: Path, batch_rows: int = 100000
) -> dict:
    """Deduplicate equivalent directed evidence; fail on conflicting normalized edges.

    For -1 rows, reversing provider/customer is a conflict. For 0 rows the
    orientation is immaterial. Malformed evidence is retained in the JSON report.
    """
    checksum = sha256_file(source)
    edges: dict[tuple[int, int], dict] = {}
    signatures: dict[tuple[int, int], tuple] = {}
    rejected = []
    conflicts = []
    duplicates = 0
    opener = bz2.open if source.name.endswith(".bz2") else open
    with opener(source, "rt", encoding="utf-8") as handle:
        for number, line in enumerate(handle, 1):
            text = line.strip()
            if not text or text.startswith("#"):
                continue
            try:
                pieces = text.split("|")
                if len(pieces) != 3:
                    raise ValueError("expected three fields")
                left, right, relationship = map(int, pieces)
                if not (0 <= left <= MAX_ASN and 0 <= right <= MAX_ASN) or left == right:
                    raise ValueError("invalid ASN range or self-edge")
                if relationship not in {-1, 0}:
                    raise ValueError("unsupported relationship")
            except ValueError as exc:
                rejected.append({"line": number, "evidence": text, "reason": str(exc)})
                continue
            low, high = sorted((left, right))
            key = (low, high)
            signature = (relationship, left if relationship == -1 else low)
            row = dict(
                snapshot_date=snapshot,
                asn1=left,
                asn2=right,
                asn_low=low,
                asn_high=high,
                relationship=relationship,
                source="CAIDA serial-1 inferred topology",
                source_file=source.name,
                source_sha256=checksum,
            )
            if key in edges:
                if signatures[key] != signature:
                    conflicts.append({"first": edges[key], "conflicting": row, "line": number})
                else:
                    duplicates += 1
                continue
            edges[key] = row
            signatures[key] = signature
    report = {
        "rejected_rows": rejected,
        "conflicts": conflicts,
        "duplicate_rows": duplicates,
        "baseline_edge_count": len(edges),
    }
    write_json(relationships.parent / "caida_quality.json", report)
    if conflicts:
        raise PipelineError(
            "Conflicting CAIDA relationships; inspect caida_quality.json (no baseline published)"
        )
    ordered = [edges[key] for key in sorted(edges)]
    write_rows(relationships, ordered, CAIDA, batch_rows)
    write_rows(baseline, ordered, BASELINE, batch_rows)
    return report
