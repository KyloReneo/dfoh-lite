"""Build a historical RRC00 IPv4 + CAIDA graph, before the reported event."""

import argparse
import bz2
import gzip
import json
import struct
from datetime import UTC, datetime
from itertools import groupby
from pathlib import Path
from tempfile import TemporaryDirectory

from dfoh.ingestion.manifest import sha256_file

from .sample import pair

HEADER = struct.Struct("!IHHI")
SHORT = struct.Struct("!H")


def sequence(raw):
    """Four-byte AS_SEQUENCE only, collapsing prepends and rejecting loops."""
    path = []
    i = 0
    while i < len(raw):
        kind, count = raw[i : i + 2]
        if kind != 2 or not count:
            return ()
        path.extend(struct.unpack_from(f"!{count}I", raw, i + 2))
        i += 2 + 4 * count
    normalized = tuple(n for n, _ in groupby(path))
    if len(set(normalized)) != len(normalized) or any(
        n <= 0 or n == 23456 or 64512 <= n <= 65535 or n >= 4200000000 for n in normalized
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


def graph(raw, day, output):
    if output.exists():
        raise FileExistsError(output)
    cutoff = datetime.strptime(day, "%Y%m%d").replace(tzinfo=UTC)
    source = raw / f"bview.{day}.0000.gz"
    caida = raw / f"{day[:6]}01.as-rel.txt.bz2"
    links = set()
    with bz2.open(caida, "rt") as f:
        for line in f:
            if not line.startswith("#"):
                a, b = map(int, line.split("|")[:2])
                if a != b:
                    links.add(pair(a, b))
    count = len(links)
    distinct = set()
    with gzip.open(source, "rb") as stream:
        while header := stream.read(HEADER.size):
            stamp, kind, sub, size = HEADER.unpack(header)
            if size > 100000000:
                raise ValueError("Unexpected MRT record size")
            data = stream.read(size)
            if len(data) != size:
                raise ValueError("Truncated MRT record")
            if (kind, sub) != (13, 2):
                continue
            if stamp > cutoff.timestamp():
                raise ValueError("Post-cutoff RIB record")
            distinct.update(rib_attributes(data))
    if not count or not distinct:
        raise ValueError("Empty historical graph input")
    print(day, len(distinct), "distinct RIB attributes", flush=True)
    directed = set()
    for raw_path in distinct:
        path = sequence(raw_path)
        directed.update(zip(path, path[1:], strict=False))
    links.update(pair(a, b) for a, b in directed)
    output.parent.mkdir(exist_ok=True, parents=True)
    with TemporaryDirectory(dir=output.parent) as tmp:
        stage = Path(tmp) / "graph"
        stage.mkdir()
        for name, rows in (("links", links), ("directed", directed)):
            with (stage / f"{name}.tsv").open("w", encoding="ascii", newline="\n") as f:
                for a, b in sorted(rows):
                    f.write(f"{a}\t{b}\n")
        meta = dict(
            date=day,
            caida_edges=count,
            combined_edges=len(links),
            directed_rib_edges=len(directed),
            sha256={
                p.name: sha256_file(p)
                for p in (source, caida, stage / "links.tsv", stage / "directed.tsv")
            },
        )
        (stage / "graph.json").write_text(
            json.dumps(meta, indent=2), encoding="utf-8", newline="\n"
        )
        stage.rename(output)
    print(meta, flush=True)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--raw", type=Path, required=True)
    p.add_argument("--day", choices=["20220203", "20220817"], required=True)
    p.add_argument("--graphs", type=Path, required=True)
    args = p.parse_args()
    graph(args.raw, args.day, args.graphs / args.day)
