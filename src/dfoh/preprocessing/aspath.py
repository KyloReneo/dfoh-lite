"""Isolated AS-path policy; only consecutive prepends may be collapsed."""

from dataclasses import dataclass, field
from enum import StrEnum

from dfoh.config import FilterConfig
from dfoh.constants import MAX_ASN, PRIVATE_ASN_RANGES, RESERVED_ASNS


class DropReason(StrEnum):
    MISSING = "missing_as_path"
    EMPTY = "empty_as_path"
    AS_SET = "as_set_present"
    CONFEDERATION = "confederation_present"
    INVALID = "invalid_asn"
    PRIVATE = "private_asn"
    RESERVED = "reserved_asn"
    LOOP = "as_loop"


@dataclass(frozen=True)
class NormalizationResult:
    accepted: bool
    raw_path: str | None
    normalized_path: tuple[int, ...] = ()
    origin_asn: int | None = None
    drop_reason: DropReason | None = None
    flags: frozenset[str] = field(default_factory=frozenset)


def is_private_asn(asn: int) -> bool:
    """Return whether an ASN is in an RFC 6996 private-use range."""
    return any(low <= asn <= high for low, high in PRIVATE_ASN_RANGES)


def is_reserved_asn(asn: int) -> bool:
    """Return whether an ASN is an unusable special topology node."""
    return asn in RESERVED_ASNS


def collapse_prepends(path: list[int]) -> list[int]:
    """Collapse adjacent duplicates without globally deduplicating ASNs."""
    return [asn for index, asn in enumerate(path) if index == 0 or asn != path[index - 1]]


def normalize_as_path(raw: str | None, config: FilterConfig | None = None) -> NormalizationResult:
    """Validate topology nodes and path syntax, returning an explicit decision."""
    config = config or FilterConfig()

    def reject(reason: DropReason) -> NormalizationResult:
        return NormalizationResult(False, raw, drop_reason=reason)

    if raw is None:
        return reject(DropReason.MISSING)
    if not raw.strip():
        return reject(DropReason.EMPTY)
    if "{" in raw or "}" in raw:
        return reject(DropReason.AS_SET)
    if any(character in raw for character in "()[]"):
        return reject(DropReason.CONFEDERATION)
    tokens = raw.split()
    if any(not token.isascii() or not token.isdecimal() for token in tokens):
        return reject(DropReason.INVALID)
    path = [int(token) for token in tokens]
    if any(asn < 0 or asn > MAX_ASN for asn in path):
        return reject(DropReason.INVALID)
    if config.drop_private_asns and any(is_private_asn(asn) for asn in path):
        return reject(DropReason.PRIVATE)
    if config.drop_reserved_asns and any(is_reserved_asn(asn) for asn in path):
        return reject(DropReason.RESERVED)
    collapsed = collapse_prepends(path)
    # Loops are evaluated after consecutive collapse, even if prepends are retained.
    if config.drop_loops and len(set(collapsed)) != len(collapsed):
        return reject(DropReason.LOOP)
    flags = set()
    if config.collapse_consecutive_prepends:
        if collapsed != path:
            flags.add("prepends_collapsed")
        path = collapsed
    if len(path) < 2:
        flags.add("insufficient_asns_for_edge")
    if len(path) > 65535:
        return reject(DropReason.INVALID)
    return NormalizationResult(True, raw, tuple(path), path[-1], flags=frozenset(flags))
