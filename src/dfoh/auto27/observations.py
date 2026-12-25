"""Build the opening graph, window candidates and reconciled path evidence."""

import bz2
import csv
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import UTC, datetime
from functools import lru_cache
from itertools import pairwise

from pybgpkit_parser import Parser

from dfoh.exports.ml_topological import COLUMNS
from dfoh.exports.path_evidence import Support
from dfoh.features.dataset import candidate_identifier
from dfoh.features.topological import TopologyGraph, validate_candidate_pair
from dfoh.ingestion.ripe_ris import generate_update_filenames
from dfoh.preprocessing.aspath import normalize_as_path

from .deltas import deltas
from .sources import opening


def pair(a, b):
    return (a, b) if a < b else (b, a)


def baseline(relations, rib):
    edges = set()
    with bz2.open(relations, "rt", encoding="utf-8") as f:
        for line in f:
            if not line.strip() or line.startswith("#"):
                continue
            a, b, _ = line.split("|", 2)
            edges.add(validate_candidate_pair(int(a), int(b)))
    if not edges:
        raise ValueError("Empty relationships file")
    with rib.open(encoding="ascii") as f:
        for line in f:
            edges.update(pair(a, b) for a, b in pairwise(map(int, line.split())))
    return edges


@dataclass
class Candidate:
    peers: set = field(default_factory=set)
    prefixes: set = field(default_factory=set)
    intervals: set = field(default_factory=set)
    paths: dict = field(default_factory=dict)

    def add(self, event, path, hop):
        self.peers.add(event.peer_asn)
        self.prefixes.add(event.prefix)
        self.intervals.add(int(event.timestamp // 300))
        t = datetime.fromtimestamp(event.timestamp, UTC)
        if path not in self.paths:
            self.paths[path] = Support(hop, t, t, 1)
        else:
            p = self.paths[path]
            p.count += 1
            p.first = min(t, p.first)
            p.last = max(t, p.last)


def observe(files, edges, config):
    ris = config.sources.ripe_ris
    start, end = ris.updates_start, ris.updates_end
    first, last = start.timestamp(), end.timestamp()
    candidates: dict[tuple[int, int], Candidate] = defaultdict(Candidate)

    @lru_cache(maxsize=100000)
    def parse(raw):
        return normalize_as_path(raw, config.filters).normalized_path

    @lru_cache(maxsize=100000)
    def new_links(path):
        return [(i, p) for i, (a, b) in enumerate(pairwise(path)) if (p := pair(a, b)) not in edges]

    def announcements(begin, stop):
        for name in generate_update_filenames(begin, stop):
            decoded = False
            for event in Parser(str(files[name].resolve())):
                decoded = True
                if event.elem_type == "A" and ":" not in event.prefix and event.as_path:
                    yield event
            if not decoded:
                raise ValueError(f"No BGP records decoded from {name}")

    # Finish the pre-window history before caching any candidate decisions.
    rib = opening(start)
    if rib < start:
        rib_epoch = rib.timestamp()
        for event in announcements(rib, start):
            if rib_epoch <= event.timestamp < first:
                edges.update(pair(a, b) for a, b in pairwise(parse(event.as_path)))
    for event in announcements(start, end):
        if first <= event.timestamp < last:
            path = parse(event.as_path)
            for i, key in new_links(path):
                candidates[key].add(event, path, i)
    return dict(candidates)


def handoff(work, edges, candidates, config):
    with (work / "graph.tsv").open("w", encoding="ascii", newline="\n") as f:
        for a, b in sorted(edges):
            f.write(f"{a}\t{b}\n")
    graph = TopologyGraph(edges)
    nodes = {x for e in edges for x in e}
    pairs = sorted(candidates)
    with (
        (work / "links.csv").open("w", newline="", encoding="ascii") as links,
        (work / "paths.csv").open("w", newline="", encoding="ascii") as paths,
    ):
        w = csv.writer(links)
        w.writerow(COLUMNS)
        evidence = csv.writer(paths)
        evidence.writerow(
            [
                *COLUMNS[:3],
                "as_path",
                "hop_index",
                "first_seen_utc",
                "last_seen_utc",
                "path_observation_count",
                "origin_adjacent",
                "in_last_six",
            ]
        )
        for (a, b), values in zip(pairs, deltas(graph, nodes, pairs), strict=True):
            c = candidates[a, b]
            key = (
                candidate_identifier(config.run.run_id, str(config.run.detection_date), a, b),
                a,
                b,
            )
            n = len(c.intervals)
            w.writerow(
                [
                    *key,
                    min(p.first for p in c.paths.values()).isoformat(),
                    max(p.last for p in c.paths.values()).isoformat(),
                    sum(p.count for p in c.paths.values()),
                    len(c.peers),
                    len(c.prefixes),
                    n,
                    "one_interval" if n == 1 else "repeated_within_window",
                    sum(p.count for path, p in c.paths.items() if p.hop == len(path) - 2),
                    *values,
                ]
            )
            for path, p in sorted(c.paths.items()):
                evidence.writerow([*key, *p.metadata(path).values()])
    return graph
