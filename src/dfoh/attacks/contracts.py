"""Synthetic attack handoff only; this module does not generate attacks.

Type-1 insertions must preserve the victim as the final ASN. For example,
[2914,3356,64500] with attacker 64496 becomes [2914,3356,64496,64500].
"""

import pyarrow as pa

from dfoh.exceptions import PipelineError
from dfoh.preprocessing.aspath import normalize_as_path
from dfoh.preprocessing.schemas import ATTACKS as SYNTHETIC_ATTACK_SCHEMA
from dfoh.preprocessing.schemas import validate_table


def validate_synthetic_attacks(table: pa.Table, baseline: set[tuple[int, int]]) -> None:
    """Validate the schema and Type-1 safety rules without generating examples."""
    validate_table(table, SYNTHETIC_ATTACK_SCHEMA)
    seen = set()
    for row in table.to_pylist():
        original, forged = row["original_path"], row["forged_path"]
        attacker, victim = row["attacker_asn"], row["victim_asn"]
        normalized = normalize_as_path(" ".join(map(str, original)))
        forged_result = normalize_as_path(" ".join(map(str, forged)))
        edge = (min(attacker, victim), max(attacker, victim))
        if (
            row["sample_id"] in seen
            or not normalized.accepted
            or not forged_result.accepted
            or not original
            or victim != original[-1]
            or not forged
            or victim != forged[-1]
            or attacker == victim
            or attacker in original
            or edge in baseline
            or len(set(forged)) != len(forged)
            or edge != (row["forged_asn_low"], row["forged_asn_high"])
            or row["label"] not in {0, 1}
        ):
            raise PipelineError("Invalid synthetic attack sample")
        if row["attack_type"] == "type-1" and forged != original[:-1] + [attacker, victim]:
            raise PipelineError("Type-1 must insert attacker immediately before the victim origin")
        seen.add(row["sample_id"])
