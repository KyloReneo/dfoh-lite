"""Parity checks for the accelerated features and the published forest."""

import json
from itertools import combinations
from pathlib import Path

import numpy as np
import pytest

from dfoh.exports.full import FEATURES
from dfoh.features.peering import PEERING, peering_features
from dfoh.features.topological import FeatureComputer, TopologyGraph
from dfoh.ingestion.manifest import sha256_file

pytest.importorskip("numba")
pd = pytest.importorskip("pandas")
pytest.importorskip("sklearn")


def test_bridges_and_accelerated_deltas():
    from scripts.main27.sample import connected_core
    from scripts.main27.topology import compute

    # A wheel, an attached triangle and a separate component exercise both BFS modes.
    spokes = [(1, i) for i in range(2, 81)]
    rim = [(i, i + 1) for i in range(2, 80)] + [(2, 80)]
    links = spokes + rim + [(2, 81), (81, 82), (82, 83), (81, 83), (84, 85)]
    g = TopologyGraph(links)
    core, bridges = connected_core(g, 1)
    assert core == set(range(1, 84)) and bridges == {(2, 81)}
    pairs = [p for p in combinations([1, 2, 3, 6, 35, 80, 81, 82, 83], 2) if p not in bridges]
    actual = compute(g, set(range(1, 86)), pairs, batch=11)
    ordinary = FeatureComputer(g, pairs)
    expected = [ordinary.compute(*pair).values for pair in pairs]
    np.testing.assert_allclose(actual, expected, rtol=1e-10, atol=1e-10)
    with pytest.raises(ValueError, match="disconnected"):
        compute(g, set(range(1, 86)), [(2, 81)])


def test_masked_peering_uses_same_view_for_both_classes():
    from scripts.main27.build import distances

    edges = [(1, 2), (1, 3), (2, 3), (2, 4), (3, 4)]
    graph = TopologyGraph(edges)
    pairs = [(1, 2), (1, 4), (2, 3)]
    attrs = [{1: {"A", "C"}, 2: {"A"}, 3: {"B"}, 4: {"A", "B"}} for _ in range(4)] + [{1: {"only"}}]
    measured = dict(distances(graph, pairs, attrs))
    for i, pair in enumerate(pairs):
        view = TopologyGraph(e for e in edges if e != pair)
        reference = peering_features(view, {pair}, attrs)[pair]
        for name in PEERING:
            assert measured[name][i] == pytest.approx(reference[name])


def test_released_data_and_model_replay():
    from scripts.main27.score import predict
    from scripts.main27.train import evaluate, load_data

    root = Path(__file__).resolve().parents[2] / "experiments" / "main27"
    summary = json.loads((root / "dataset.json").read_text())
    metrics = json.loads((root / "metrics.json").read_text())
    assert metrics["dataset_sha256"] == sha256_file(root / "dataset.json")
    assert metrics["model_sha256"] == sha256_file(root / "main_rf.npz")
    train, train_labels = load_data(root, "train", summary)
    assert train.shape == (60000, 27) and int(train_labels.sum()) == 30000
    assert len(set(FEATURES)) == 27 and metrics["fit"] + metrics["tune"] == len(train)
    test, labels = load_data(root, "test", summary)
    assert test.shape == (18000, 27) and int(labels.sum()) == 9000
    predictions = pd.read_csv(root / "test_predictions.csv", float_precision="round_trip")
    scores = predict(root / "main_rf.npz", test)
    np.testing.assert_allclose(scores, predictions.score, atol=1e-12, rtol=0)
    np.testing.assert_array_equal(labels, predictions.label)
    np.testing.assert_array_equal(scores >= 0.5, predictions.prediction)
    assert evaluate(labels, scores) == pytest.approx(metrics["metrics"])
    with pytest.raises(ValueError, match="ordered"):
        predict(root / "main_rf.npz", test[test.columns[::-1]])
