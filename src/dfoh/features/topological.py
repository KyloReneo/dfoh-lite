"""Exact DFOH delta features on independent, unweighted candidate perturbations.

Paper: NSDI 2024, section 6.2.1 and Appendix D, Table 2.
Reference: bgproutes-io/forged_origin_hijacks_detection,
commit 10fd97af3f58798a1e84c5e182cf3805b4a36035, core/topological/main.
The reference's spelling, column order, vertex-count shortest path and
all-zero-before fallback are intentional parts of this specification.
The signed difference follows the PAPER: before minus after. The reference
code uses the opposite sign; its sign convention is intentionally not copied.
"""

import math
from collections import Counter, defaultdict, deque
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Protocol

from dfoh.constants import MAX_ASN, RESERVED_ASNS

FEATURE_VERSION = "dfoh-delta18-v2"
REFERENCE_COMMIT = "10fd97af3f58798a1e84c5e182cf3805b4a36035"
FEATURE_NAMES = (
    "degree_centrality_as1", "degree_centrality_as2",
    "average_neighbor_degree_as1", "average_neighbor_degree_as2",
    "triangles_as1", "triangles_as2", "clustering_as1", "clustering_as2",
    "eccentricity_as1", "eccentricity_as2",
    "harmonic_centrality_as1", "harmonic_centrality_as2",
    "closeness_centrality_as1", "closeness_centrality_as2",
    "shortest_path", "jaccard", "adamic_adar", "preferential_attachement",
)
_EMPTY: frozenset[int] = frozenset()


class Graph(Protocol):
    @property
    def node_count(self) -> int: ...

    def neighbors(self, node: int) -> frozenset[int]: ...

    def contains(self, node: int) -> bool: ...


def _validate_asn(node: int) -> None:
    if (not isinstance(node, int) or isinstance(node, bool)
            or not 0 <= node <= MAX_ASN or node in RESERVED_ASNS):
        raise ValueError(f"Reserved or invalid topology ASN: {node}")


def validate_candidate_pair(first: int, second: int) -> tuple[int, int]:
    _validate_asn(first)
    _validate_asn(second)
    if first == second:
        raise ValueError("Candidate endpoints must be distinct")
    return min(first, second), max(first, second)


class TopologyGraph:
    """Immutable adjacency; candidates absent from the topology remain absent."""

    def __init__(self, edges: Iterable[tuple[int, int]], *, nodes: Iterable[int] = ()):
        adjacency: dict[int, set[int]] = {}
        for node in nodes:
            _validate_asn(node)
            adjacency.setdefault(node, set())
        for left, right in edges:
            _validate_asn(left)
            _validate_asn(right)
            if left == right:
                raise ValueError("Self-loops are not topology adjacencies")
            adjacency.setdefault(left, set()).add(right)
            adjacency.setdefault(right, set()).add(left)
        self._adjacency = {node: frozenset(neighbors) for node, neighbors in adjacency.items()}

    @property
    def node_count(self) -> int:
        return len(self._adjacency)

    def neighbors(self, node: int) -> frozenset[int]:
        return self._adjacency.get(node, _EMPTY)

    def contains(self, node: int) -> bool:
        return node in self._adjacency


class _EdgeView:
    """Only two adjacency sets differ; never copy or mutate the base graph."""

    def __init__(self, base: TopologyGraph, u: int, v: int, *, present: bool):
        self.base = base
        self.added = frozenset((u, v)) if present else _EMPTY
        self.overrides = {
            u: (base.neighbors(u) - {v}) | ({v} if present else _EMPTY),
            v: (base.neighbors(v) - {u}) | ({u} if present else _EMPTY),
        }
        self._node_count = base.node_count + sum(not base.contains(n) for n in self.added)

    @property
    def node_count(self) -> int:
        return self._node_count

    def neighbors(self, node: int) -> frozenset[int]:
        return self.overrides.get(node, self.base.neighbors(node))

    def contains(self, node: int) -> bool:
        return node in self.added or self.base.contains(node)


def shortest_distances(graph: Graph, source: int) -> dict[int, int]:
    """One exact unweighted BFS; unreachable vertices are not represented."""
    if not graph.contains(source):
        raise ValueError(f"Missing topology node: {source}")
    distances = {source: 0}
    queue = deque([source])
    while queue:
        node = queue.popleft()
        for neighbor in graph.neighbors(node):
            if neighbor not in distances:
                distances[neighbor] = distances[node] + 1
                queue.append(neighbor)
    return distances


def degree_centrality(graph: Graph, node: int) -> float:
    return len(graph.neighbors(node)) / (graph.node_count - 1) if graph.node_count > 1 else 1.0


def average_neighbor_degree(graph: Graph, node: int) -> float:
    neighbors = graph.neighbors(node)
    return sum(len(graph.neighbors(n)) for n in neighbors) / len(neighbors) if neighbors else 0.0


def triangles(graph: Graph, node: int) -> int:
    neighbors = graph.neighbors(node)
    return sum(len(neighbors & graph.neighbors(n)) for n in neighbors) // 2


def clustering(graph: Graph, node: int, *, triangle_count: int | None = None) -> float:
    degree = len(graph.neighbors(node))
    count = triangles(graph, node) if triangle_count is None else triangle_count
    return 2.0 * count / (degree * (degree - 1)) if degree > 1 else 0.0


def eccentricity(distances: Mapping[int, int]) -> int:
    """Reference auxiliary routine: maximum finite, reachable distance."""
    return max(distances.values())


def harmonic_centrality(distances: Mapping[int, int]) -> float:
    levels = Counter(distances.values())
    return math.fsum(levels[d] / d for d in sorted(levels) if d)


def closeness_centrality(graph: Graph, distances: Mapping[int, int]) -> float:
    total = sum(distances.values())
    reachable = len(distances) - 1
    return (reachable / total) * (reachable / (graph.node_count - 1)) if total and graph.node_count > 1 else 0.0


def shortest_path(distances: Mapping[int, int], target: int) -> int:
    """The reference uses len(nx.shortest_path(...)), counting vertices."""
    if target not in distances:
        raise ValueError("Candidate endpoints are disconnected")
    return distances[target] + 1


def jaccard(graph: Graph, u: int, v: int) -> float:
    first, second = graph.neighbors(u), graph.neighbors(v)
    union = first | second
    return len(first & second) / len(union) if union else 0.0


def adamic_adar(graph: Graph, u: int, v: int) -> float:
    common = graph.neighbors(u) & graph.neighbors(v)
    return math.fsum(1.0 / math.log(len(graph.neighbors(n))) for n in sorted(common))


def preferential_attachment(graph: Graph, u: int, v: int) -> int:
    return len(graph.neighbors(u)) * len(graph.neighbors(v))


def node_features(graph: Graph, node: int, distances: Mapping[int, int]) -> tuple[float, ...]:
    count = triangles(graph, node)
    return (
        degree_centrality(graph, node), average_neighbor_degree(graph, node),
        float(count), clustering(graph, node, triangle_count=count),
        float(eccentricity(distances)), harmonic_centrality(distances),
        closeness_centrality(graph, distances),
    )


def _raw_vector(
    graph: Graph, u: int, v: int, first: tuple[float, ...], second: tuple[float, ...],
    distance: int,
) -> tuple[float, ...]:
    endpoints = tuple(value for pair in zip(first, second, strict=True) for value in pair)
    return endpoints + (
        float(distance), jaccard(graph, u, v), adamic_adar(graph, u, v),
        float(preferential_attachment(graph, u, v)),
    )


@dataclass(frozen=True)
class FeatureResult:
    values: tuple[float, ...]
    before_fallback: str | None
    edge_preexisting: bool


class FeatureComputer:
    """Share base-node summaries and only requested partner distances, O(V+N) cache.

    Modified-graph BFS results belong to a single candidate and are released.
    Each before/after BFS supplies eccentricity, harmonic, closeness and pair
    distance together. No approximate distances or truncated searches are used.
    """

    def __init__(self, graph: TopologyGraph, pairs: Iterable[tuple[int, int]] = ()):
        self.graph = graph
        self.targets: dict[int, set[int]] = defaultdict(set)
        for u, v in pairs:
            self.targets[u].add(v)
            self.targets[v].add(u)
        self._base_cache: dict[int, tuple[tuple[float, ...], dict[int, int | None]]] = {}

    def _base_node(self, node: int, partner: int) -> tuple[tuple[float, ...], int | None]:
        cached = self._base_cache.get(node)
        if cached is None or partner not in cached[1]:
            distances = shortest_distances(self.graph, node)
            targets = self.targets[node] | {partner} | (set(cached[1]) if cached else set())
            cached = (node_features(self.graph, node, distances),
                      {target: distances.get(target) for target in targets})
            self._base_cache[node] = cached
        return cached[0], cached[1][partner]

    def compute(self, first: int, second: int) -> FeatureResult:
        u, v = validate_candidate_pair(first, second)
        graph = self.graph
        preexisting = v in graph.neighbors(u)
        before = (0.0,) * len(FEATURE_NAMES)
        fallback = None
        if not graph.contains(u) or not graph.contains(v):
            fallback = "missing_endpoint"
        elif preexisting:
            view = _EdgeView(graph, u, v, present=False)
            distances = shortest_distances(view, u)
            if v not in distances:
                fallback = "disconnected_before"
            else:
                before = _raw_vector(
                    view, u, v, node_features(view, u, distances),
                    node_features(view, v, shortest_distances(view, v)),
                    shortest_path(distances, v),
                )
        else:
            features_u, distance = self._base_node(u, v)
            if distance is None:
                fallback = "disconnected_before"
            else:
                features_v, _ = self._base_node(v, u)
                before = _raw_vector(graph, u, v, features_u, features_v, distance + 1)

        if preexisting:
            features_u, distance = self._base_node(u, v)
            features_v, _ = self._base_node(v, u)
            assert distance is not None
            after = _raw_vector(graph, u, v, features_u, features_v, distance + 1)
        else:
            view = _EdgeView(graph, u, v, present=True)
            distances = shortest_distances(view, u)
            after = _raw_vector(
                view, u, v, node_features(view, u, distances),
                node_features(view, v, shortest_distances(view, v)),
                shortest_path(distances, v),
            )
        # Paper section 6.2.1: f(G) - f(G'), before minus after.
        values = tuple(b - a for b, a in zip(before, after, strict=True))
        if len(values) != 18 or not all(math.isfinite(value) for value in values):
            raise ValueError("Undefined/non-finite after-perturbation features; publication aborted")
        return FeatureResult(values, fallback, preexisting)
