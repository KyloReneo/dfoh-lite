"""Exact batched 18-column deltas for connected, known training endpoints."""

import argparse
import json
import time
from pathlib import Path

import numba as nb
import numpy as np

from dfoh.features.topological import FEATURE_NAMES, FeatureComputer, TopologyGraph
from dfoh.ingestion.manifest import sha256_file

from .sample import edges, records


@nb.njit(cache=True)
def _stats(ptr, adj):
    n = len(ptr) - 1
    total = np.zeros(n, np.int64)
    tri = np.zeros(n, np.int64)
    mark = np.full(n, -1, np.int32)
    for u in range(n):
        for i in range(ptr[u], ptr[u + 1]):
            v = adj[i]
            mark[v] = u
            total[u] += ptr[v + 1] - ptr[v]
        for i in range(ptr[u], ptr[u + 1]):
            v = adj[i]
            if v <= u:
                continue
            for j in range(ptr[v], ptr[v + 1]):
                w = adj[j]
                if w > v and mark[w] == u:
                    tri[u] += 1
                    tri[v] += 1
                    tri[w] += 1
    return total, tri


@nb.njit(cache=True)
def _bfs(ptr, adj, root, other, queue, d):
    """Expand sparse frontiers, switching to reverse scans on dense levels."""
    n = len(d)
    d.fill(-1)
    d[root] = 0
    queue[0] = root
    left, right, level = 0, 1, 0
    while left < right:
        end = right
        if right - left > max(32, n // 48):
            for v in range(n):
                if d[v] >= 0:
                    continue
                for j in range(ptr[v], ptr[v + 1]):
                    if d[adj[j]] == level:
                        d[v] = level + 1
                        queue[end] = v
                        end += 1
                        break
        else:
            for i in range(left, right):
                u = queue[i]
                for j in range(ptr[u], ptr[u + 1]):
                    v = adj[j]
                    if d[v] < 0 and not (u == root and v == other):
                        d[v] = level + 1
                        queue[end] = v
                        end += 1
        left, right = right, end
        level += 1
    return level


@nb.njit(cache=True)
def _central(du, dv, height):
    # After adding u-v, distance from u is min(d_u, 1 + d_v).
    h = np.zeros(height, np.int64)
    h2 = np.zeros(height, np.int64)
    for i in range(len(du)):
        if du[i] > 0:
            h[du[i]] += 1
            h2[min(du[i], dv[i] + 1)] += 1
    ecc = 0
    reach = 0
    a = b = 0
    harmonic = updated = 0.0
    for i in range(1, height):
        if h2[i]:
            ecc = i
        reach += h[i]
        a += h[i] * i
        b += h2[i] * i
        harmonic += h[i] / i
        updated += h2[i] / i
    scale = reach / (len(du) - 1)
    return height - 1 - ecc, harmonic - updated, reach / a * scale - reach / b * scale


@nb.njit(cache=True)
def _clustering(tri, degree):
    return 2.0 * tri / (degree * (degree - 1)) if degree > 1 else 0.0


@nb.njit(cache=True)
def _delta(ptr, adj, totals, tri, u, v, out, queue, du, dv):
    hu = _bfs(ptr, adj, u, v, queue, du)
    if du[v] < 0:
        out[0] = np.nan
        return
    hv = _bfs(ptr, adj, v, u, queue, dv)
    i, j = ptr[u], ptr[v]
    exists = 0
    common = 0
    while i < ptr[u + 1] and j < ptr[v + 1]:
        a, b = adj[i], adj[j]
        if a == b:
            common += 1
        if a <= b:
            i += 1
        if b <= a:
            j += 1
    for i in range(ptr[u], ptr[u + 1]):
        if adj[i] == v:
            exists = 1
            break
    m = ptr[u + 1] - ptr[u] - exists
    n = ptr[v + 1] - ptr[v] - exists
    for k in range(2):
        x, deg, other = (u, m, n) if k == 0 else (v, n, m)
        total = totals[x] - exists * (other + 1)
        triangles = tri[x] - exists * common
        out[k] = deg / (len(du) - 1) - (deg + 1) / (len(du) - 1)
        out[2 + k] = total / deg - (total + other + 1) / (deg + 1)
        out[4 + k] = -common
        out[6 + k] = _clustering(triangles, deg) - _clustering(triangles + common, deg + 1)
    out[8], out[10], out[12] = _central(du, dv, hu)
    out[9], out[11], out[13] = _central(dv, du, hv)
    out[14] = du[v] - 1
    union = m + n - common
    out[15] = common / union - common / (union + 2)
    # The common neighbors and their degrees are unchanged.
    out[16] = 0.0
    out[17] = -(m + n + 1)


@nb.njit(parallel=True)
def _batch(ptr, adj, totals, tri, pairs):
    out = np.empty((len(pairs), 18))
    scratch = np.empty((nb.get_num_threads(), 3, len(ptr) - 1), np.int32)
    for i in nb.prange(len(pairs)):
        work = scratch[nb.get_thread_id()]
        _delta(ptr, adj, totals, tri, pairs[i, 0], pairs[i, 1], out[i], work[0], work[1], work[2])
    return out


def compute(graph, nodes, pairs, batch=2048):
    order = sorted(nodes, key=lambda x: (-len(graph.neighbors(x)), x))
    index = {x: i for i, x in enumerate(order)}
    ptr = np.cumsum([0] + [len(graph.neighbors(x)) for x in order], dtype=np.int64)
    adj = np.fromiter(
        (i for x in order for i in sorted(index[y] for y in graph.neighbors(x))), dtype=np.int32
    )
    totals, tri = _stats(ptr, adj)
    data = np.array([(index[a], index[b]) for a, b in pairs], dtype=np.int32)
    if any(a >= b for a, b in pairs):
        raise ValueError("Pairs must be canonical")
    result = np.empty((len(data), 18))
    start = time.monotonic()
    for pos in range(0, len(data), batch):
        part = data[pos : pos + batch]
        result[pos : pos + batch] = _batch(ptr, adj, totals, tri, part)
        if not np.isfinite(result[pos : pos + len(part)]).all():
            raise ValueError("Training pair disconnected before insertion")
        print(
            f"Topology {pos + len(part)}/{len(data)} in {time.monotonic() - start:.1f}s", flush=True
        )
    return result


def verified_samples(work):
    summary = json.loads((work / "sampling.json").read_text())
    if sha256_file(work / "samples.csv") != summary["samples_sha256"]:
        raise ValueError("Sample checksum mismatch")
    return summary, list(records(work / "samples.csv"))


def run(graph_file, work, threads):
    summary, rows = verified_samples(work)
    if sha256_file(graph_file) != summary["inputs"]["graph"]["sha256"]:
        raise ValueError("Graph checksum mismatch")
    nb.set_num_threads(threads)
    links = edges(graph_file)
    graph = TopologyGraph(links)
    pairs = [(int(r["asn_low"]), int(r["asn_high"])) for r in rows]
    values = compute(graph, {u for e in links for u in e}, pairs)
    # Check randomly ordered examples of each class using the repository implementation.
    check = FeatureComputer(graph)
    indices = [
        i
        for label in ("0", "1")
        for i in [j for j, r in enumerate(rows) if r["label"] == label][:6]
    ]
    for i in indices:
        np.testing.assert_allclose(
            values[i], check.compute(*pairs[i]).values, atol=1e-9, rtol=1e-10
        )
    with (work / "delta.npz").open("xb") as f:
        np.savez_compressed(
            f,
            values=values,
            pairs=np.asarray(pairs),
            columns=FEATURE_NAMES,
            sample_hash=summary["samples_sha256"],
            verified=len(indices),
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--graph", type=Path, required=True)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--threads", type=int, default=min(6, nb.get_num_threads()))
    args = parser.parse_args()
    run(args.graph, args.work, args.threads)
