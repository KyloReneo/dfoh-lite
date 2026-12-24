"""Offline checks for path support, voting, historical graph parsing and releases."""

import struct

import pytest

pd = pytest.importorskip("pandas")


def test_ties_alert_and_empty_abstains():
    from scripts.main27.vote import vote

    assert vote([0.5, 0.12]) == dict(
        paths=2, positive_votes=1, vote_share=0.5, tie=True, decision="alert"
    )
    assert vote([0.999, 0.4, 0.45])["decision"] == "no_alert"
    assert vote([])["decision"] == "abstain"
    assert vote([])["vote_share"] is None
    for bad in ([float("nan")], [-0.1], [1.1]):
        with pytest.raises(ValueError):
            vote(bad)


def test_one_vote_per_path_including_repeated_announcements():
    from scripts.main27.vote import summarize

    frame = pd.DataFrame(
        dict(
            link_row=[0, 0, 0, 1],
            score=[0.99, 0.3, 0.4, 0.7],
            path_observation_count=[10000, 1, 1, 5],
            passes_checks=[1, 1, 0, 0],
        )
    )
    result = summarize(frame)
    assert list(result.decision) == ["no_alert", "alert"]
    assert list(result.checked_decision) == ["alert", "abstain"]
    assert result.iloc[0].observations == 10002


def test_repeated_paths_rejected():
    from scripts.main27.vote import score_rows

    frame = pd.DataFrame(dict(candidate_id=["a", "a"], as_path=["1 2", "1 2"]))
    with pytest.raises(ValueError, match="repeated"):
        score_rows(frame, None)


def test_rib_prepend_and_ambiguity():
    pytest.importorskip("sklearn")
    from scripts.main27.replay_graph import rib_attributes, sequence

    raw = struct.pack("!BBIII", 2, 3, 7, 7, 8)
    attr = bytes([0x40, 2, len(raw)]) + raw
    entry = struct.pack("!HIH", 1, 100, len(attr)) + attr
    row = struct.pack("!IBH", 0, 0, 1) + entry
    assert list(rib_attributes(row)) == [raw]
    assert sequence(raw) == (7, 8)
    assert not sequence(struct.pack("!BBIII", 2, 3, 7, 8, 7))
    assert not sequence(struct.pack("!BBII", 1, 2, 7, 8))
    with pytest.raises(ValueError, match="Truncated"):
        list(rib_attributes(row[:-1]))


def test_published_replay():
    from scripts.main27.verify_votes import verify

    verify()
