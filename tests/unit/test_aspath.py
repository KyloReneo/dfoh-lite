import pytest

from dfoh.config import FilterConfig
from dfoh.preprocessing.aspath import normalize_as_path


@pytest.mark.parametrize(
    "raw,reason",
    [
        (None, "missing_as_path"),
        ("", "empty_as_path"),
        ("   ", "empty_as_path"),
        ("1 {2,3}", "as_set_present"),
        ("1 (2 3)", "confederation_present"),
        ("1 [2 3]", "confederation_present"),
        ("1 64512", "private_asn"),
        ("1 65534", "private_asn"),
        ("1 4200000000", "private_asn"),
        ("1 4294967294", "private_asn"),
        ("1 0", "reserved_asn"),
        ("1 65535", "reserved_asn"),
        ("1 23456", "reserved_asn"),
        ("1 4294967295", "reserved_asn"),
        ("1 2 1 3", "as_loop"),
        ("1 abc", "invalid_asn"),
        ("1 4294967296", "invalid_asn"),
        ("1 -2", "invalid_asn"),
        ("1 1.2", "invalid_asn"),
    ],
)
def test_rejected(raw, reason):
    result = normalize_as_path(raw)
    assert not result.accepted
    assert result.drop_reason == reason


@pytest.mark.parametrize(
    "raw,path",
    [("1 2 3", (1, 2, 3)), ("1 2 2 2 3", (1, 2, 3)), ("1 100000", (1, 100000)), ("1", (1,))],
)
def test_accepted(raw, path):
    result = normalize_as_path(raw)
    assert result.accepted and result.normalized_path == path
    assert result.origin_asn == path[-1]
    if len(path) == 1:
        assert "insufficient_asns_for_edge" in result.flags


def test_policy_overrides():
    assert normalize_as_path("1 64512", FilterConfig(drop_private_asns=False)).accepted
    assert normalize_as_path("1 0", FilterConfig(drop_reserved_asns=False)).accepted
    assert normalize_as_path("1 2 1", FilterConfig(drop_loops=False)).normalized_path == (1, 2, 1)
    assert normalize_as_path(
        "1 1 2", FilterConfig(collapse_consecutive_prepends=False)
    ).normalized_path == (1, 1, 2)
