"""Build separate labelled link samples from historical files. No live routing."""

import argparse
import csv
import json
import random
from collections import Counter, defaultdict
from pathlib import Path

import numpy as np
from sklearn.cluster import KMeans
from threadpoolctl import threadpool_limits

from dfoh.features.topological import TopologyGraph
from dfoh.ingestion.manifest import sha256_file

# Same special group as the NSDI authors' core/sampling/main/utils.py.
TIER1 = {
    174,
    209,
    286,
    701,
    1239,
    1299,
    2828,
    2914,
    3257,
    3320,
    3356,
    3491,
    5511,
    6453,
    6461,
    6762,
    6830,
    7018,
    12956,
    6939,
    1273,
    9002,
    4637,
    7473,
}


def pair(a, b):
    return (a, b) if a < b else (b, a)


def edges(file):
    with file.open(encoding="ascii") as f:
        return {pair(*map(int, line.split())) for line in f}


def records(file):
    with file.open(encoding="utf-8-sig", newline="") as f:
        yield from csv.DictReader(f)


def write_rows(path, rows):
    with path.open("x", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator="\n")
        w.writeheader()
        w.writerows(rows)


def connected_core(graph, root):
    """Iterative DFS, identifying bridges so hiding a normal edge keeps a path."""
    start = {root: 0}
    low = {root: 0}
    stack = [(root, None, iter(graph.neighbors(root)))]
    bridges = set()
    while stack:
        u, parent, children = stack[-1]
        child = next(children, None)
        if child is None:
            stack.pop()
            if parent is not None:
                low[parent] = min(low[parent], low[u])
                if low[u] > start[parent]:
                    bridges.add(pair(u, parent))
        elif child not in start:
            start[child] = low[child] = len(start)
            stack.append((child, u, iter(graph.neighbors(child))))
        elif child != parent:
            low[u] = min(low[u], start[child])
    return set(start), bridges


def clusters(degree, cones, seed):
    nodes = sorted(n for n in degree if n not in TIER1 and cones.get(n, 1) <= 4400)
    x = np.array([(degree[n], cones.get(n, 1)) for n in nodes], dtype=float)
    with threadpool_limits(limits=1):
        for k in range(min(20, len(nodes) // 10), 1, -1):
            labels = KMeans(n_clusters=k, n_init="auto", random_state=seed).fit_predict(x)
            if min(np.bincount(labels, minlength=k)) >= 10:
                return dict(zip(nodes, map(int, labels), strict=True)) | {
                    n: k for n in TIER1 & degree.keys()
                }
    raise ValueError("Insufficient ASes for clustering")


def reservoir(rng, rib, core, blocked, forbidden, bridges):
    """One uniformly drawn witness per normal link and up to 16 per origin."""
    valid = {}
    base = defaultdict(list)
    directions = set()
    seen_edge = Counter()
    seen_origin = Counter()
    with rib.open(encoding="ascii") as f:
        for line in f:
            raw = line.split("\t", 1)[0].strip()
            p = tuple(map(int, raw.split()))
            directions.update(zip(p, p[1:], strict=False))
            if len(p) < 3 or raw in forbidden or p[-1] not in core or len(set(p)) != len(p):
                continue
            origin = p[-1]
            seen_origin[origin] += 1
            j = rng.randrange(seen_origin[origin])
            if j < 16:
                if len(base[origin]) < 16:
                    base[origin].append(raw)
                else:
                    base[origin][j] = raw
            key = pair(*p[-2:])
            if len(p) >= 4 and key not in blocked and key not in bridges:
                seen_edge[key] += 1
                if rng.randrange(seen_edge[key]) == 0:
                    valid[key] = raw
    return valid, base, directions


def generate(args):
    out = args.out
    out.mkdir(parents=True, exist_ok=False)
    rng = random.Random(args.seed)
    n = args.train_per_class + args.test_per_class
    if min(args.train_per_class, args.test_per_class) < 1:
        raise ValueError("Empty split")
    files = {k: v for k, v in vars(args).items() if isinstance(v, Path) and k != "out"}
    identities = {k: dict(name=v.name, sha256=sha256_file(v)) for k, v in files.items()}
    graph_edges = edges(args.graph)
    graph = TopologyGraph(graph_edges)
    degree = Counter(x for e in graph_edges for x in e)
    core, bridges = connected_core(graph, max(sorted(degree), key=degree.get))
    blocked = set()
    forbidden = set()
    for file in (args.aux_train, args.aux_test, args.candidates):
        for r in records(file):
            blocked.add(pair(int(r["asn_low"]), int(r["asn_high"])))
            forbidden.update(r[k] for k in ("as_path", "base_as_path") if k in r)
    cones = {int(r["asn"]): int(r["cone"]) for r in records(args.cones)}
    labels = clusters({x: degree[x] for x in core}, cones, args.seed)
    pools = defaultdict(list)
    for x in sorted(labels):
        pools[labels[x]].append(x)
    counts = Counter(
        pair(labels[a], labels[b]) for a, b in graph_edges if a in labels and b in labels
    )
    cells = sorted(counts)
    weights = [counts[c] ** 0.75 for c in cells]
    print("Reading normalized RIB and sampling witnesses", flush=True)
    valid, base, directions = reservoir(rng, args.rib, core, blocked, forbidden, bridges)
    if not valid.keys() <= graph_edges:
        raise ValueError("RIB and graph disagree")
    healthy = rng.sample(sorted(valid), n)
    used = set(healthy)
    witnesses = {valid[k] for k in healthy}
    base = {k: [p for p in v if p not in witnesses] for k, v in base.items()}
    reject = graph_edges | edges(args.previous) | edges(args.irr) | blocked
    simulated = []
    sampled = Counter()
    retries = 0
    while len(simulated) < n:
        cell = rng.choices(cells, weights=weights)[0]
        for _ in range(300):
            a, b = (rng.choice(pools[i]) for i in cell)
            key = pair(a, b)
            if a == b or key in used or key in reject:
                continue
            if rng.getrandbits(1):
                a, b = b, a
            if not base.get(a):
                a, b = b, a
            if not base.get(a):
                continue
            witness = rng.choice(base[a])
            raw = f"{witness} {b}"
            if str(b) in witness.split() or raw in forbidden:
                continue
            base[a].remove(witness)
            used.add(key)
            simulated.append((key, raw))
            sampled[cell] += 1
            break
        else:
            retries += 1
            if retries > n + 1000:
                raise ValueError("Insufficient feasible pairs")
    rows = []
    for label, examples in enumerate(([(k, valid[k]) for k in healthy], simulated)):
        rng.shuffle(examples)
        for i, ((a, b), raw) in enumerate(examples):
            path = tuple(map(int, raw.split()))
            witness = path[:-1] if label else path
            if (
                pair(*path[-2:]) != (a, b)
                or len(set(path)) != len(path)
                or any(
                    v not in graph.neighbors(u) for u, v in zip(witness, witness[1:], strict=False)
                )
                or ((a, b) in graph_edges) != (label == 0)
                or (a, b) in blocked
            ):
                raise ValueError("Invalid sampled link")
            rows.append(
                dict(
                    split="train" if i < args.train_per_class else "test",
                    asn_low=a,
                    asn_high=b,
                    label=label,
                    as_path=raw,
                    base_as_path=" ".join(map(str, witness)),
                    bgp_low_high=int((a, b) in directions or path[-2] == a),
                    bgp_high_low=int((b, a) in directions or path[-2] == b),
                )
            )
    if (
        len(used) != len(rows)
        or len({r["base_as_path"] for r in rows}) != len(rows)
        or len({r["as_path"] for r in rows}) != len(rows)
    ):
        raise ValueError("Sample or witness reuse")
    rng.shuffle(rows)
    write_rows(out / "samples.csv", rows)
    write_rows(
        out / "clusters.csv",
        [
            dict(
                left=c[0],
                right=c[1],
                links=counts[c],
                weight=w / sum(weights),
                simulated=sampled[c],
            )
            for c, w in zip(cells, weights, strict=True)
        ],
    )
    summary = dict(
        seed=args.seed,
        train_per_class=args.train_per_class,
        test_per_class=args.test_per_class,
        blocked_pairs=len(blocked),
        nodes=len(degree),
        edges=len(graph_edges),
        core=len(core),
        bridges=len(bridges),
        eligible_normal=len(valid),
        clusters={k: len(v) for k, v in pools.items()},
        redrawn_cells=retries,
        inputs=identities,
        samples_sha256=sha256_file(out / "samples.csv"),
    )
    (out / "sampling.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(summary, flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in (
        "graph",
        "previous",
        "irr",
        "cones",
        "rib",
        "aux-train",
        "aux-test",
        "candidates",
        "out",
    ):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--seed", type=int, default=20240416)
    parser.add_argument("--train-per-class", type=int, default=30000)
    parser.add_argument("--test-per-class", type=int, default=9000)
    generate(parser.parse_args())
