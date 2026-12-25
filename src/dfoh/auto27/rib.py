"""Extract normalized IPv4 paths from an archived RIPE RIS TABLE_DUMP_V2 RIB."""

import gzip
import struct
from datetime import UTC, datetime
from itertools import groupby
from pathlib import Path
from tempfile import TemporaryDirectory

from dfoh.ingestion.manifest import read_json, sha256_file, write_json
from dfoh.preprocessing.aspath import is_private_asn, is_reserved_asn

HEADER = struct.Struct("!IHHI")
SHORT = struct.Struct("!H")


def sequence(raw):
    """Four-byte AS_SEQUENCE only, collapsing prepends and rejecting loops."""
    path: list[int] = []
    i = 0
    while i < len(raw):
        kind, count = raw[i : i + 2]
        if kind != 2 or not count:
            return ()
        path.extend(struct.unpack_from(f"!{count}I", raw, i + 2))
        i += 2 + 4 * count
    normalized = tuple(n for n, _ in groupby(path))
    if len(set(normalized)) != len(normalized) or any(
        is_private_asn(n) or is_reserved_asn(n) for n in normalized
    ):
        return ()
    return normalized


def rib_attributes(record):
    """RFC 6396 TABLE_DUMP_V2 RIB_IPV4_UNICAST attribute blocks."""
    if record[4] > 32:
        raise ValueError("Invalid IPv4 prefix length")
    pos = 5 + (record[4] + 7) // 8
    entries = SHORT.unpack_from(record, pos)[0]
    pos += 2
    for _ in range(entries):
        end = pos + 8 + SHORT.unpack_from(record, pos + 6)[0]
        if end > len(record):
            raise ValueError("Truncated RIB entry")
        i = pos + 8
        while i < end:
            flags, kind = record[i], record[i + 1]
            if flags & 16:
                length = SHORT.unpack_from(record, i + 2)[0]
                i += 4
            else:
                length = record[i + 2]
                i += 3
            if i + length > end:
                raise ValueError("Truncated path attribute")
            if kind == 2:
                yield record[i : i + length]
                break
            i += length
        pos = end
    if pos != len(record):
        raise ValueError("Unexpected trailing bytes")


def extract(source: Path, cache: Path) -> Path:
    """Cache compact path lists by input content, never accept incomplete extractions."""
    digest = sha256_file(source)
    base = cache / ("rib-v1-" + digest[:24])
    output = base / "paths.txt"
    if base.exists():
        info = read_json(base / "manifest.json")
        if info.get("source") != digest or info.get("paths") != sha256_file(output):
            raise ValueError(f"Cached RIB failed validation: {base}")
        return output
    stamp = int(
        datetime.strptime(source.name, "bview.%Y%m%d.%H%M.gz").replace(tzinfo=UTC).timestamp()
    )
    print("Reading", source.name, flush=True)
    distinct: dict[bytes, None] = {}
    with gzip.open(source, "rb") as stream:
        while header := stream.read(HEADER.size):
            ts, kind, sub, size = HEADER.unpack(header)
            if size > 100000000:
                raise ValueError("Unexpected MRT record size")
            data = stream.read(size)
            if len(data) != size:
                raise ValueError("Truncated MRT record")
            if (kind, sub) != (13, 2):
                continue
            if ts != stamp:
                raise ValueError("RIB timestamp mismatch")
            for attr in rib_attributes(data):
                distinct.setdefault(attr, None)
    if not distinct:
        raise ValueError("RIB contains no IPv4 paths")
    cache.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=cache) as tmp:
        stage = Path(tmp) / "rib"
        stage.mkdir()
        seen = set()
        with (stage / output.name).open("w", encoding="ascii", newline="\n") as f:
            for attr in distinct:
                path = sequence(attr)
                if len(path) < 2:
                    continue
                packed = struct.pack(f"!{len(path)}I", *path)
                if packed not in seen:
                    f.write(" ".join(map(str, path)) + "\n")
                    seen.add(packed)
        if not seen:
            raise ValueError("RIB contains no usable AS paths")
        write_json(
            stage / "manifest.json",
            dict(source=digest, paths=sha256_file(stage / output.name), count=len(seen)),
        )
        stage.rename(base)
    print("Retained", len(seen), "distinct paths", flush=True)
    return output
