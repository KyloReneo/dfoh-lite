import pyarrow as pa
import pytest

from dfoh.attacks.contracts import SYNTHETIC_ATTACK_SCHEMA, validate_synthetic_attacks
from dfoh.exceptions import PipelineError

BASE = dict(
    sample_id="s1",
    base_path_id="p1",
    attacker_asn=64496,
    victim_asn=64500,
    original_path=[2914, 3356, 64500],
    forged_path=[2914, 3356, 64496, 64500],
    forged_asn_low=64496,
    forged_asn_high=64500,
    attack_type="type-1",
    label=1,
    generation_seed=42,
    validation_status="valid",
)


def test_contract():
    validate_synthetic_attacks(pa.Table.from_pylist([BASE], schema=SYNTHETIC_ATTACK_SCHEMA), set())
    with pytest.raises(PipelineError):
        validate_synthetic_attacks(
            pa.Table.from_pylist([BASE], schema=SYNTHETIC_ATTACK_SCHEMA), {(64496, 64500)}
        )


@pytest.mark.parametrize(
    "changes",
    [
        {"attacker_asn": 64500},
        {"attacker_asn": 3356},
        {"victim_asn": 3356},
        {"forged_path": [2914, 3356, 64500, 64496]},
        {"forged_path": [2914, 3356, 2914, 64500]},
        {"forged_path": [2914, 64496, 3356, 64500]},
        {"original_path": [2914, 64512, 64500]},
        {"label": 2},
    ],
)
def test_rejected(changes):
    with pytest.raises(PipelineError):
        validate_synthetic_attacks(
            pa.Table.from_pylist([BASE | changes], schema=SYNTHETIC_ATTACK_SCHEMA), set()
        )
