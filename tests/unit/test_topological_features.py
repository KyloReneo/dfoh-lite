"""Hand-derived oracle cases for every DFOH column; no graph-library dependency."""

import math
from collections import Counter

import pytest

from dfoh.features import topological as features
from dfoh.features.topological import FEATURE_NAMES, FeatureComputer, TopologyGraph

PATH_EDGES = [(1, 2), (2, 3), (3, 4)]
# Before: path 1-2-3-4. After inserting 1-3: triangle 1-2-3 plus 3-4.
# All quantities below are BEFORE minus AFTER, from these explicit adjacency lists.
PATH_DELTA = (
    -1 / 3, -1 / 3, -1 / 2, -1 / 6, -1, -1, -1, -1 / 3,
    1, 1, -2 / 3, -1 / 2, -1 / 4, -1 / 4, 1, 1 / 4, 0, -4,
)


@pytest.mark.parametrize("index,name,expected", [
    (i, name, value) for i, (name, value) in enumerate(zip(FEATURE_NAMES, PATH_DELTA, strict=True))
])
def test_each_feature_matches_independent_path_chord_oracle(index, name, expected):
    graph = TopologyGraph(PATH_EDGES)
    result = FeatureComputer(graph).compute(1, 3)
    assert len(result.values) == 18
    assert FEATURE_NAMES[index] == name
    assert result.values[index] == pytest.approx(expected)
    assert result.before_fallback is None
    assert not result.edge_preexisting


@pytest.mark.parametrize("edges,nodes,pair,reason,expected", [
    ([(1, 2), (2, 3), (1, 3)], (), (1, 3), None,
     (-1/2, -1/2, 0, 0, -1, -1, -1, -1, 1, 1, -1/2, -1/2, -1/3, -1/3, 1, 2/3, 0, -3)),
    ([(1, 2), (2, 3)], (), (1, 2), "disconnected_before",
     (-1/2, -1, -2, -1, 0, 0, 0, 0, -2, -1, -3/2, -2, -2/3, -1, -2, 0, 0, -2)),
    ([(1, 2), (3, 4)], (), (1, 3), "disconnected_before",
     (-2/3, -2/3, -3/2, -3/2, 0, 0, 0, 0, -2, -2, -5/2, -5/2, -3/4, -3/4, -2, 0, 0, -4)),
    ([(1, 2), (2, 3)], (), (1, 4), "missing_endpoint",
     (-2/3, -1/3, -3/2, -2, 0, 0, 0, 0, -2, -3, -5/2, -11/6, -3/4, -1/2, -2, 0, 0, -2)),
    ([(8, 9)], (), (1, 2), "missing_endpoint",
     (-1/3, -1/3, -1, -1, 0, 0, 0, 0, -1, -1, -1, -1, -1/3, -1/3, -2, 0, 0, -1)),
    ([], (), (1, 2), "missing_endpoint",
     (-1, -1, -1, -1, 0, 0, 0, 0, -1, -1, -1, -1, -1, -1, -2, 0, 0, -1)),
    ([], (1, 2), (1, 2), "disconnected_before",
     (-1, -1, -1, -1, 0, 0, 0, 0, -1, -1, -1, -1, -1, -1, -2, 0, 0, -1)),
])
def test_all_18_normal_bridge_disconnected_missing_and_empty_cases(edges, nodes, pair, reason, expected):
    graph = TopologyGraph(edges, nodes=nodes)
    before = {n: graph.neighbors(n) for n in {v for edge in edges for v in edge} | set(nodes)}
    result = FeatureComputer(graph).compute(*pair)
    assert result.values == pytest.approx(expected)
    assert result.before_fallback == reason
    assert all(math.isfinite(value) for value in result.values)
    assert before == {n: graph.neighbors(n) for n in before}
    assert graph.node_count == len(before)


def test_paper_before_minus_after_sign_for_node_and_pair_features():
    result = FeatureComputer(TopologyGraph(PATH_EDGES)).compute(1, 3)
    values = dict(zip(FEATURE_NAMES, result.values, strict=True))
    # Insertion raises degree from 1/3 to 2/3: paper difference is negative.
    assert values["degree_centrality_as1"] == pytest.approx(1/3 - 2/3)
    assert values["triangles_as1"] == 0 - 1
    # Insertion reduces eccentricity and vertex-count shortest path: positive.
    assert values["eccentricity_as1"] == 3 - 2
    assert values["shortest_path"] == 3 - 2
    assert values["jaccard"] == pytest.approx(1/2 - 1/4)
    assert values["preferential_attachement"] == 2 - 6


@pytest.mark.parametrize("edges,pair,reason", [
    ([(1, 2), (3, 4)], (1, 3), "disconnected_before"),
    ([(1, 2)], (1, 3), "missing_endpoint"),
])
def test_zero_before_fallback_yields_negative_after_features(edges, pair, reason):
    result = FeatureComputer(TopologyGraph(edges)).compute(*pair)
    assert result.before_fallback == reason
    assert all(value <= 0 for value in result.values)
    assert result.values[0] < 0
    assert result.values[14] == -2  # 0 BEFORE minus two-vertex AFTER path.


def test_underlying_metric_definitions_and_zero_denominators():
    graph = TopologyGraph(PATH_EDGES, nodes=[99])
    distances = features.shortest_distances(graph, 1)
    assert features.degree_centrality(graph, 1) == 1/4
    assert features.average_neighbor_degree(graph, 1) == 2
    assert features.triangles(graph, 1) == features.clustering(graph, 1) == 0
    assert features.eccentricity(distances) == 3  # Unrelated isolate is not infinity.
    assert features.harmonic_centrality(distances) == pytest.approx(11/6)
    assert features.closeness_centrality(graph, distances) == 3/8  # WF correction.
    assert features.shortest_path(distances, 3) == 3  # Vertex count, not two hops.
    assert features.jaccard(graph, 1, 3) == 1/2
    assert features.adamic_adar(graph, 1, 3) == pytest.approx(1/math.log(2))
    assert features.preferential_attachment(graph, 1, 3) == 2
    isolated = features.shortest_distances(graph, 99)
    assert features.average_neighbor_degree(graph, 99) == 0
    assert features.eccentricity(isolated) == features.harmonic_centrality(isolated) == 0
    assert features.closeness_centrality(graph, isolated) == 0
    assert features.clustering(graph, 99) == 0
    assert features.jaccard(TopologyGraph([], nodes=[1, 2]), 1, 2) == 0
    with pytest.raises(ValueError, match="disconnected"):
        features.shortest_path(distances, 99)
    with pytest.raises(ValueError, match="Missing"):
        features.shortest_distances(graph, 100)
    assert features.degree_centrality(TopologyGraph([], nodes=[1]), 1) == 1


def test_removed_edge_retains_isolated_vertices_and_denominators():
    graph = TopologyGraph([(1, 2), (2, 3)])
    view = features._EdgeView(graph, 1, 2, present=False)
    assert view.node_count == 3
    assert view.contains(1) and not view.neighbors(1)
    assert features.degree_centrality(view, 1) == 0
    assert graph.neighbors(1) == frozenset([2])


def test_batch_cache_reuses_only_exact_base_summaries(monkeypatch):
    graph = TopologyGraph([(1, 2), (2, 3), (3, 4), (4, 5)])
    pairs = [(1, 3), (1, 4)]
    expected = [FeatureComputer(graph).compute(*pair) for pair in pairs]
    original = features.shortest_distances
    calls = Counter()

    def tracked(view, source):
        if view is graph:
            calls[source] += 1
        return original(view, source)

    monkeypatch.setattr(features, "shortest_distances", tracked)
    computer = FeatureComputer(graph, pairs)
    assert [computer.compute(*pair) for pair in pairs] == expected
    assert calls == Counter({1: 1, 3: 1, 4: 1})


def test_candidate_order_reversal_and_repetition_cannot_contaminate_graph():
    graph = TopologyGraph(PATH_EDGES)
    pairs = [(1, 3), (1, 99), (1, 2), (2, 4), (3, 4)]
    computer = FeatureComputer(graph, pairs)
    original_nodes = graph.node_count
    original = {n: graph.neighbors(n) for n in range(1, 5)}
    for pair in pairs + pairs[::-1]:
        assert computer.compute(*pair) == FeatureComputer(graph).compute(*reversed(pair))
    assert graph.node_count == original_nodes
    assert not graph.contains(99)
    assert original == {n: graph.neighbors(n) for n in original}


@pytest.mark.parametrize("node", [0, 23456, 65535, 4294967295, -1, 4294967296, True, 1.5])
def test_invalid_asns_are_errors_not_missing_value_substitutes(node):
    with pytest.raises(ValueError, match="invalid"):
        FeatureComputer(TopologyGraph([(1, 2)])).compute(1, node)


@pytest.mark.parametrize("pair", [(64512, 65534), (4200000000, 4294967294)])
def test_private_asns_are_valid_and_canonical(pair):
    result = FeatureComputer(TopologyGraph([pair])).compute(*pair)
    assert result.edge_preexisting
    assert len(result.values) == 18


def test_self_loop_input_and_candidate_rejected():
    with pytest.raises(ValueError, match="Self-loops"):
        TopologyGraph([(1, 1)])
    with pytest.raises(ValueError, match="distinct"):
        FeatureComputer(TopologyGraph([(1, 2)])).compute(1, 1)


def test_feature_order_is_exact_reference_order_not_dictionary_order():
    assert len(FEATURE_NAMES) == len(set(FEATURE_NAMES)) == 18
    assert FEATURE_NAMES[8:14] == (
        "eccentricity_as1", "eccentricity_as2", "harmonic_centrality_as1",
        "harmonic_centrality_as2", "closeness_centrality_as1", "closeness_centrality_as2",
    )
    assert FEATURE_NAMES[-4:] == ("shortest_path", "jaccard", "adamic_adar", "preferential_attachement")
