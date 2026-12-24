"""Opt-in checks that drive the installed BGPKIT parser over real MRT bytes.

These tests are deselected by default (``addopts = ["-m", "not real_mrt"]``).
Run them explicitly with::

    python -m pytest -m real_mrt

They never download anything. By default they decode the committed minimal MRT
fixture; set ``DFOH_REAL_MRT_FILE`` to a local RIPE RIS or RouteViews file to
exercise a real archive instead.
"""

import pytest

from dfoh.config import ParserConfig
from dfoh.ingestion.mrt_parser import MRTParser

pytestmark = pytest.mark.real_mrt


@pytest.fixture(scope="session")
def decoded_summary(bgpkit_parser_module, real_mrt_file):
    """Decode the real MRT file once per session, without retaining every record.

    A full RIPE RIS update file holds hundreds of thousands of elements, so the
    records are consumed as a stream and only aggregates are kept.
    """
    parser = MRTParser(ParserConfig(backend="python"))
    summary = {
        "count": 0,
        "announcements": 0,
        "withdrawals": 0,
        "with_path": 0,
        "prefixes": set(),
        "first_announcement": None,
    }
    for record in parser.records(real_mrt_file, "rrc00", "update"):
        summary["count"] += 1
        if record.message_type == "announcement":
            summary["announcements"] += 1
        else:
            summary["withdrawals"] += 1
        if record.as_path_raw is not None:
            summary["with_path"] += 1
        if len(summary["prefixes"]) < 1000:
            summary["prefixes"].add(record.prefix)
        if summary["first_announcement"] is None and record.message_type == "announcement":
            summary["first_announcement"] = record
    return summary


def test_python_backend_decodes_real_mrt(
    bgpkit_parser_module, real_mrt_file, decoded_summary
):
    """The Python binding must decode real MRT into normalized records."""
    parser = MRTParser(ParserConfig(backend="python"))
    assert parser.backend == "python"
    assert decoded_summary["count"] > 0, "the real MRT file produced no parser elements"
    assert decoded_summary["announcements"] + decoded_summary["withdrawals"] == (
        decoded_summary["count"]
    )
    record = decoded_summary["first_announcement"]
    assert record is not None
    assert record.record_type == "update"
    assert record.collector == "rrc00"
    assert record.message_type == "announcement"
    assert record.source_file == real_mrt_file.name
    assert record.event_time.utcoffset().total_seconds() == 0
    assert record.prefix


def test_python_backend_matches_committed_expectations(
    bgpkit_parser_module, real_mrt_file, decoded_summary
):
    """Decoded values must match what the committed fixture encodes."""
    if real_mrt_file.name != "mrt_minimal.mrt":
        pytest.skip("Expectations are specific to the committed minimal fixture")
    assert decoded_summary["count"] == 3
    assert decoded_summary["announcements"] == 2
    assert decoded_summary["withdrawals"] == 1
    record = decoded_summary["first_announcement"]
    assert record.as_path_raw == "59919 49367"
    assert record.peer_asn == 59919
    assert record.next_hop == "192.0.2.254"
    assert record.prefix == "203.0.113.0/24"


def test_withdrawals_have_no_as_path(bgpkit_parser_module, real_mrt_file, decoded_summary):
    """Withdrawals must not carry an AS path or next hop."""
    parser = MRTParser(ParserConfig(backend="python"))
    withdrawals = 0
    for record in parser.records(real_mrt_file, "rrc00", "update"):
        if record.message_type != "withdrawal":
            continue
        withdrawals += 1
        assert record.as_path_raw is None
        assert record.next_hop is None
    assert withdrawals == decoded_summary["withdrawals"]
    assert withdrawals > 0, "the fixture must contain a withdrawal"


def test_parser_count_matches_decoded_records(
    bgpkit_parser_module, real_mrt_file, decoded_summary
):
    """``Parser.count()`` must agree with the number of decoded elements."""
    counted = bgpkit_parser_module.Parser(url=str(real_mrt_file.resolve())).count()
    assert counted == decoded_summary["count"]


def test_real_mrt_dialect_is_the_documented_one(bgpkit_parser_module, real_mrt_file):
    """The installed binding must expose the dialect the adapter expects."""
    parser = bgpkit_parser_module.Parser(url=str(real_mrt_file.resolve()))
    checked = 0
    for element in parser:
        item = element.to_dict()
        assert item["elem_type"] in {"A", "W"}
        assert isinstance(item["timestamp"], float)
        assert isinstance(item["prefix"], str)
        assert item["as_path"] is None or isinstance(item["as_path"], str)
        assert item["next_hop"] is None or isinstance(item["next_hop"], str)
        checked += 1
    assert checked > 0, "the real MRT file produced no parser elements"


def test_inspection_counts_real_mrt(bgpkit_parser_module, real_mrt_file, config):
    """The count inspection must report consistent counts for real MRT."""
    from dfoh.config import Config
    from dfoh.ingestion.inspection import inspect_mrt

    data = config.model_dump(mode="json")
    data["parser"]["backend"] = "python"
    # Use production batch sizes: the shared test config uses batch_rows=2,
    # which would create one Parquet row group per two records.
    data["parser"]["batch_rows"] = 100000
    data["storage"]["parquet_row_group_size"] = 100000
    result = inspect_mrt(real_mrt_file, "update", Config.model_validate(data))
    counts = result["counts"]
    assert counts["records"] > 0
    assert counts["announcements"] + counts["withdrawals"] == counts["records"]
    assert counts["accepted_paths"] + counts["rejected_paths"] <= counts["announcements"]
    assert counts["rejected_paths"] == sum(counts["rejection_counts_by_reason"].values())
    assert counts["observed_edges"] >= 0
    if real_mrt_file.name != "mrt_minimal.mrt":
        pytest.skip("Exact expectations are specific to the committed minimal fixture")
    assert counts["records"] == 3
    assert counts["announcements"] == 2
    assert counts["withdrawals"] == 1
    assert counts["accepted_paths"] == 1
    assert counts["rejected_paths"] == 1
    assert counts["rejection_counts_by_reason"] == {"as_set_present": 1}
    assert counts["observed_edges"] == 1
