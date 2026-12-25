"""Reproduce the anomaly benchmarks and check inductive scoring boundaries."""

import pytest

np = pytest.importorskip("numpy")
pd = pytest.importorskip("pandas")
pytest.importorskip("sklearn")


def test_cut_does_not_break_ties():
    from scripts.anomaly.run import threshold

    tied = np.array([3, 3, 2, 1, 1])
    assert (tied >= threshold(tied, 0.2)).sum() == 0
    unique = np.arange(7500)
    assert (unique >= threshold(unique)).sum() == 150
    with pytest.raises(ValueError):
        threshold([np.nan])


def test_line_graph_excludes_self_and_other_queries():
    from scripts.anomaly.data import context

    ref = np.array([[10.0], [20.0], [30.0], [70.0]])
    edges = np.array([[1, 2], [2, 3], [2, 4], [5, 6]])
    fit, counts = context(ref, edges, edges, leave_self_out=True)
    np.testing.assert_array_equal(counts, [2, 2, 2, 0])
    np.testing.assert_allclose(fit.ravel(), [25, 20, 15, 0])
    mapped, counts = context(ref, edges, np.array([[0, 2], [1, 6], [0, 0], [0, 2]]))
    np.testing.assert_array_equal(counts, [3, 2, 0, 3])
    np.testing.assert_allclose(mapped.ravel(), [20, 40, 0, 20])


def test_link_tie_and_abstention():
    from scripts.anomaly.report import observed_votes

    data = pd.DataFrame(dict(link_row=[0, 0, 1], passes_checks=[1, 1, 0]))
    votes = observed_votes(data, np.array([1, 0, 1]), 1)
    assert list(votes.checked_decision) == ["alert", "abstain"]


def test_saved_experiment():
    from scripts.anomaly.data import ROOT
    from scripts.anomaly.report import build

    build(ROOT, check=True)
