"""Sample observed and simulated paths for this window's auxiliary forests."""

import csv
import random
from collections import Counter, defaultdict
from itertools import accumulate, pairwise

import numpy as np
from sklearn.cluster import KMeans
from threadpoolctl import threadpool_limits

from dfoh.features.bidirectionality import registered_directions
from dfoh.features.fit_paths import train
from dfoh.features.path_patterns import encode, read_cones

from .observations import pair

SEED = 20240415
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


def witnesses(rib, edges, rng):
    """Sample one supported path per terminal link and up to 16 per origin."""
    by_link = {}
    by_origin: dict[int, list[tuple[int, ...]]] = defaultdict(list)
    origins: Counter[int] = Counter()
    terminals: Counter[tuple[int, int]] = Counter()
    previous = set()
    with rib.open(encoding="ascii") as f:
        for line in f:
            path = tuple(map(int, line.split()))
            links = [pair(a, b) for a, b in pairwise(path)]
            previous.update(links)
            if len(path) < 3 or not all(e in edges for e in links):
                continue
            origin = path[-1]
            origins[origin] += 1
            pool = by_origin[origin]
            if len(pool) < 16:
                pool.append(path)
            else:
                index = rng.randrange(origins[origin])
                if index < 16:
                    pool[index] = path
            if len(path) >= 4:
                edge = links[-1]
                terminals[edge] += 1
                if rng.randrange(terminals[edge]) == 0:
                    by_link[edge] = path
    return by_link, by_origin, previous


def simulate(edges, cones, base, blocked, normal, rng, n):
    degree = Counter(x for e in edges for x in e)
    labels = clusters(degree, cones, SEED)
    groups = defaultdict(list)
    for x, k in sorted(labels.items()):
        groups[k].append(x)
    counts: Counter[tuple[int, int]] = Counter()
    for a, b in edges:
        if a in labels and b in labels:
            if degree[a] > degree[b]:
                a, b = b, a
            counts[labels[a], labels[b]] += 1
    cells = sorted(counts)
    weights = list(accumulate(counts[c] ** 0.75 for c in cells))
    used = set(normal)
    result = {}
    for _ in range(n * 100):
        i, j = rng.choices(cells, cum_weights=weights)[0]
        a, b = rng.choice(groups[i]), rng.choice(groups[j])
        key = pair(a, b)
        if a == b or key in blocked or key in edges or key in result:
            continue
        if rng.getrandbits(1):
            a, b = b, a
        if not base.get(a):
            a, b = b, a
        if not base.get(a):
            continue
        path = rng.choice(base[a])
        if path in used or b in path:
            continue
        used.add(path)
        result[key] = (*path, b)
        if len(result) == n:
            return result
    raise ValueError("Insufficient distinct historical paths for sampling")


def build_models(work, previous_rib, files, graph, edges, candidates, cutoff, n=10000):
    rng = random.Random(SEED)
    cones = read_cones(files["cones"], cutoff)
    by_link, base, previous = witnesses(previous_rib, edges, rng)
    normal = rng.sample(list(by_link.values()), n)
    proposals = simulate(edges, cones, base, previous | set(candidates), normal, rng, n + n // 4)
    declared = registered_directions(files["radb"], set(proposals))
    simulated = [
        path for e, path in proposals.items() if e not in declared and e[::-1] not in declared
    ][:n]
    if len(simulated) != n:
        raise ValueError("Too few distinct unregistered examples")
    source = work / "training.csv"
    with source.open("x", encoding="ascii", newline="") as f:
        writer = csv.DictWriter(
            f, fieldnames=["label", "as_path", *encode(normal[0], graph, cones)]
        )
        writer.writeheader()
        for label, samples in enumerate((normal, simulated)):
            for path in samples:
                writer.writerow(
                    dict(
                        label=label, as_path=" ".join(map(str, path)), **encode(path, graph, cones)
                    )
                )
    train(source, work / "models", cutoff)
