from datetime import UTC, datetime

from dfoh.preprocessing.edges import extract_path_edges


def route(path=None, message="announcement"):
    return dict(
        event_time=datetime(2024, 4, 15, tzinfo=UTC),
        event_date=datetime(2024, 4, 15).date(),
        collector="rrc00",
        peer_asn=1,
        prefix="203.0.113.0/24",
        origin_asn=3,
        path_id="test",
        observation_id="test",
        path_sequence_id="sequence",
        source_file="fixture",
        as_path=path or [1, 2, 3],
        message_type=message,
    )


def test_edges():
    rows = list(extract_path_edges(route()))
    assert [(r["left_asn"], r["right_asn"]) for r in rows] == [(1, 2), (2, 3)]
    assert [r["is_origin_adjacent"] for r in rows] == [False, True]
    assert [r["hop_index"] for r in rows] == [0, 1]
    reverse = list(extract_path_edges(route([3, 2, 1])))
    assert reverse[0]["direction_key"] == "3>2"
    assert (reverse[0]["asn_low"], reverse[0]["asn_high"]) == (2, 3)
    assert not list(extract_path_edges(route(message="withdrawal")))
    assert not list(extract_path_edges(route([1])))
    assert len(list(extract_path_edges(route([1, 1, 2])))) == 1
