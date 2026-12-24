"""Combine AS_PATH order with directed RADb declarations at the window cutoff."""

import gzip
import re
from collections import defaultdict
from collections.abc import Iterator
from pathlib import Path

from dfoh.exceptions import PipelineError

Pair = tuple[int, int]
AS_TOKEN = r"AS[A-Z0-9_:.-]+"
POLICY = re.compile(rf"\b(?:FROM|TO)\s+({AS_TOKEN})\b")


def _objects(path: Path) -> Iterator[list[str]]:
    """Only keep aut-num and as-set records, unfolding RPSL continuation lines."""
    with gzip.open(path, "rt", encoding="latin1") as source:
        record: list[str] = []
        for line in source:
            if not line.strip():
                if record:
                    yield record
                    record = []
            elif line[0].isspace() or line.startswith("+"):
                if record:
                    record[-1] += " " + line[1:].strip().upper()
            elif line[0] not in "#%":
                if record or line.lower().startswith(("aut-num:", "as-set:")):
                    record.append(line.strip().upper())
        if record:
            yield record


def registered_directions(path: Path, pairs: set[Pair]) -> set[Pair]:
    """A policy of X naming Y contributes X -> Y, including AS-set membership."""
    nodes = {a for pair in pairs for a in pair}
    sets: dict[str, set[str]] = defaultdict(set)
    policies: dict[int, set[str]] = defaultdict(set)
    found = False
    for head, *lines in _objects(path):
        kind, _, key = head.partition(":")
        key = key.strip()
        if kind == "AS-SET":
            for line in lines:
                if line.startswith("MEMBERS:"):
                    sets[key].update(re.findall(AS_TOKEN, line.split("#")[0]))
        elif kind == "AUT-NUM" and re.fullmatch(r"AS\d+", key):
            found = True
            owner = int(key[2:])
            if owner in nodes:
                for line in lines:
                    if line.startswith(("IMPORT:", "EXPORT:", "MP-IMPORT:", "MP-EXPORT:")):
                        policies[owner].update(POLICY.findall(line.split("#")[0]))
    if not found:
        raise PipelineError("RADb contains no aut-num records")
    edges: set[Pair] = set()
    for owner, refs in policies.items():
        seen: set[str] = set()
        todo = list(refs)
        while todo:
            peer = todo.pop()
            if peer in seen or peer == "AS-ANY":
                continue
            seen.add(peer)
            if peer[2:].isdigit():
                other = int(peer[2:])
                if (min(owner, other), max(owner, other)) in pairs:
                    edges.add((owner, other))
            else:
                todo.extend(sets.get(peer, set()))
    return edges


def evidence_flags(pair: Pair, bgp: set[Pair], radb: set[Pair]) -> dict[str, int]:
    reverse = pair[::-1]
    return dict(
        bgp_low_high=int(pair in bgp),
        bgp_high_low=int(reverse in bgp),
        radb_low_high=int(pair in radb),
        radb_high_low=int(reverse in radb),
        bidi=int((pair in bgp or pair in radb) and (reverse in bgp or reverse in radb)),
    )
