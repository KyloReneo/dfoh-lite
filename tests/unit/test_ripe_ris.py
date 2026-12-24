from datetime import UTC, datetime, timedelta

import pytest

from dfoh.ingestion.ripe_ris import (
    build_ris_file_url,
    generate_update_filenames,
    generate_update_timestamps,
    validate_update_coverage,
)


def test_day():
    start = datetime(2024, 4, 15, tzinfo=UTC)
    names = generate_update_filenames(start, start + timedelta(days=1))
    assert len(names) == 288
    assert names[0] == "updates.20240415.0000.gz"
    assert names[-1] == "updates.20240415.2355.gz"
    assert "20240416" not in " ".join(names)


def test_partial_and_month_boundary():
    start = datetime(2024, 4, 30, 23, 55, tzinfo=UTC)
    names = generate_update_filenames(start, start + timedelta(minutes=10))
    assert names == ["updates.20240430.2355.gz", "updates.20240501.0000.gz"]
    assert build_ris_file_url("https://data.ris.ripe.net/rrc00/", names[-1]).endswith(
        "2024.05/" + names[-1]
    )
    with pytest.raises(ValueError):
        build_ris_file_url("https://example.org/", "../bad")
    with pytest.raises(ValueError):
        list(generate_update_timestamps(start, start, 0))
    with pytest.raises(ValueError):
        list(generate_update_timestamps(start.replace(tzinfo=None), start + timedelta(minutes=5)))


def test_coverage(tmp_path):
    path = tmp_path / "updates.20240415.0000.gz"
    path.write_bytes(b"corrupt")
    result = validate_update_coverage([path.name, "missing.gz"], [path, path], {})
    assert result["missing_files"] == ["missing.gz"]
    assert result["invalid_files"] == [path.name]
    assert result["duplicate_logical_intervals"] == [path.name]
    assert result["coverage_percentage"] == 0
