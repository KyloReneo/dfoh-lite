from datetime import UTC, datetime, timedelta

import pyarrow.parquet as pq
import pytest

from dfoh.preprocessing.routes import path_identifier, preprocess_routes
from dfoh.preprocessing.schemas import MRT, write_rows


def test_filters_and_times(config, tmp_path):
    base = dict(
        event_time=datetime(2024, 4, 15, tzinfo=UTC),
        collector="rrc00",
        record_type="update",
        message_type="announcement",
        peer_asn=1,
        prefix="203.0.113.1/24",
        as_path_raw="1 2 3",
        source_file="fixture.gz",
        source_sha256="a" * 64,
    )
    records = [
        base,
        base | {"prefix": "bad"},
        base | {"prefix": "2001:db8::/32"},
        base | {"event_time": datetime(2024, 4, 16, tzinfo=UTC)},
        base | {"message_type": "withdrawal", "as_path_raw": None},
        base | {"record_type": "rib", "event_time": datetime(2024, 4, 14, tzinfo=UTC)},
    ]
    source, clean, rejected = (
        tmp_path / name for name in ["source.parquet", "clean.parquet", "reject.parquet"]
    )
    write_rows(source, records, MRT, 2)
    metrics = preprocess_routes(source, clean, rejected, config)
    assert (
        metrics["invalid_prefix_records"]
        == metrics["filtered_ipv6_records"]
        == metrics["out_of_interval_records"]
        == 1
    )
    assert pq.read_table(clean).num_rows == 3
    assert pq.read_table(clean).to_pylist()[0]["prefix"] == "203.0.113.0/24"
    cfg = config.model_copy(
        update={
            "filters": config.filters.model_copy(
                update={"keep_announcements": False, "keep_withdrawals": False}
            )
        }
    )
    preprocess_routes(source, clean, rejected, cfg)
    assert pq.read_table(clean).num_rows == 0
    args = ("rrc00", 1, "203.0.113.0/24", base["event_time"], (1, 2, 3))
    assert path_identifier(*args) == path_identifier(*args)
    assert len(path_identifier(*args)) == 64


def test_explicit_historical_boundaries_preserve_default(config, tmp_path):
    upper = config.sources.ripe_ris.updates_start
    lower = upper - timedelta(days=1)
    microsecond = timedelta(microseconds=1)
    times = [lower - microsecond, lower, upper - microsecond, upper, upper + microsecond]
    base = dict(
        collector="rrc00", record_type="update", message_type="announcement",
        peer_asn=1, peer_ip=None, prefix="192.0.2.0/24", as_path_raw="1 2 3",
        next_hop=None, source_file="fixture.gz", source_sha256="a" * 64,
    )
    records = [base | {"event_time": stamp} for stamp in times]
    clean, rejected = tmp_path / "clean.parquet", tmp_path / "rejected.parquet"
    metrics = preprocess_routes(records, clean, rejected, config, update_time_bounds=(lower, upper))
    assert metrics["out_of_interval_records"] == 3
    assert [r["event_time"] for r in pq.read_table(clean).to_pylist()] == [lower, upper - microsecond]
    preprocess_routes(records, clean, rejected, config)
    assert [r["event_time"] for r in pq.read_table(clean).to_pylist()] == [upper, upper + microsecond]


@pytest.mark.parametrize("kind", ["naive", "offset", "equal", "reversed"])
def test_invalid_explicit_bounds_before_writing(config, tmp_path, kind):
    upper = config.sources.ripe_ris.updates_start
    lower = upper - timedelta(days=1)
    if kind == "naive":
        lower = lower.replace(tzinfo=None)
    elif kind == "offset":
        from datetime import timezone
        lower = lower.astimezone(timezone(timedelta(hours=1)))
    elif kind == "equal":
        lower = upper
    else:
        lower, upper = upper, lower
    clean = tmp_path / "clean.parquet"
    with pytest.raises(ValueError, match="UTC"):
        preprocess_routes([], clean, tmp_path / "reject.parquet", config,
                          update_time_bounds=(lower, upper))
    assert not clean.exists()


def test_explicit_bounds_reject_naive_events(config, tmp_path):
    upper = config.sources.ripe_ris.updates_start
    row = dict(event_time=upper.replace(tzinfo=None), record_type="update",
               message_type="announcement", prefix="192.0.2.0/24")
    with pytest.raises(ValueError, match="UTC"):
        preprocess_routes([row], tmp_path / "clean.parquet", tmp_path / "reject.parquet",
                          config, update_time_bounds=(upper - timedelta(days=1), upper))
