"""Regenerate the committed minimal MRT fixture.

This is a test-only *writer*. The production pipeline never encodes or decodes
MRT by hand: it always delegates decoding to BGPKIT. The fixture exists so the
opt-in ``real_mrt`` tests can drive the installed BGPKIT parser over genuine
MRT bytes without any network access.

Layout: one file, three BGP4MP_MESSAGE (MRT type 16, subtype 1) records:

1. announcement of 203.0.113.0/24 with AS path "59919 49367"
2. announcement of 198.51.100.0/24 with an AS_SET segment (must be rejected)
3. withdrawal of 203.0.113.0/24

Usage::

    python tests/fixtures/make_mrt_fixture.py
"""

import ipaddress
import struct
from pathlib import Path

TIMESTAMP = 1713139200  # 2024-04-15T00:00:00Z
PEER_AS = 59919
LOCAL_AS = 64901
PEER_IP = "192.0.2.1"
LOCAL_IP = "192.0.2.2"
BGP_MARKER = b"\xff" * 16


def prefix_bytes(prefix: str) -> bytes:
    """Encode one NLRI prefix as length byte plus significant address bytes."""
    network = ipaddress.ip_network(prefix, strict=True)
    length = network.prefixlen
    address = network.network_address.packed
    return bytes([length]) + address[: -(-length // 8)]


def attribute(flags: int, code: int, value: bytes) -> bytes:
    """Encode one BGP path attribute."""
    if len(value) > 255:
        raise ValueError("extended-length attributes are not needed by this fixture")
    return bytes([flags, code, len(value)]) + value


def as_path_attribute(segments: list[tuple[int, list[int]]]) -> bytes:
    """Encode an AS_PATH attribute from (segment type, ASNs) pairs."""
    value = b""
    for segment_type, asns in segments:
        value += bytes([segment_type, len(asns)])
        value += b"".join(struct.pack("!H", asn) for asn in asns)
    return attribute(0x40, 2, value)


def bgp_update(nlri: bytes, withdrawn: bytes = b"", attributes: bytes = b"") -> bytes:
    """Encode a BGP UPDATE message with the given NLRI and path attributes."""
    body = struct.pack("!H", len(withdrawn)) + withdrawn
    body += struct.pack("!H", len(attributes)) + attributes
    body += nlri
    length = 16 + 2 + 1 + len(body)
    return BGP_MARKER + struct.pack("!H", length) + b"\x02" + body


def mrt_record(message: bytes) -> bytes:
    """Wrap a BGP message in a BGP4MP_MESSAGE (type 16, subtype 1) record."""
    body = struct.pack("!HHH", PEER_AS, LOCAL_AS, 0)  # peer AS, local AS, interface
    body += struct.pack("!H", 1)  # AFI: IPv4
    body += ipaddress.ip_address(PEER_IP).packed
    body += ipaddress.ip_address(LOCAL_IP).packed
    body += message
    # MRT common header: timestamp, type, subtype, body length.
    return struct.pack("!IHHI", TIMESTAMP, 16, 1, len(body)) + body


def build() -> bytes:
    """Return the complete fixture file content."""
    origin = attribute(0x40, 1, b"\x00")
    next_hop = attribute(0x40, 3, ipaddress.ip_address("192.0.2.254").packed)

    plain_path = as_path_attribute([(2, [PEER_AS, 49367])])  # AS_SEQUENCE
    set_path = as_path_attribute([(1, [64512])])  # AS_SET

    announcement = bgp_update(
        prefix_bytes("203.0.113.0/24"), attributes=origin + plain_path + next_hop
    )
    as_set_announcement = bgp_update(
        prefix_bytes("198.51.100.0/24"), attributes=origin + set_path + next_hop
    )
    withdrawal = bgp_update(b"", withdrawn=prefix_bytes("203.0.113.0/24"))

    return mrt_record(announcement) + mrt_record(as_set_announcement) + mrt_record(withdrawal)


def main() -> None:
    """Write the fixture next to this script."""
    target = Path(__file__).parent / "mrt_minimal.mrt"
    target.write_bytes(build())
    print(f"wrote {target} ({target.stat().st_size} bytes)")


if __name__ == "__main__":
    main()