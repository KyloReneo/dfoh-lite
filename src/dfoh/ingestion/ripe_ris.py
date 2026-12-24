"""Deterministic RIS inventory and integrity-aware coverage."""

from collections import Counter
from collections.abc import Iterable, Iterator
from datetime import datetime, timedelta
from pathlib import Path
from urllib.parse import urljoin

from dfoh.ingestion.downloader import existing_valid


def generate_update_timestamps(
    start: datetime, end: datetime, interval_minutes: int = 5
) -> Iterator[datetime]:
    """Yield aligned UTC timestamps; end is exclusive."""
    if start.utcoffset() != timedelta(0) or end.utcoffset() != timedelta(0):
        raise ValueError("Require timezone-aware UTC timestamps")
    if interval_minutes <= 0 or end <= start:
        raise ValueError("Require a positive interval and end > start")
    current = start
    while current < end:
        yield current
        current += timedelta(minutes=interval_minutes)


def generate_update_filenames(
    start: datetime, end: datetime, interval_minutes: int = 5
) -> list[str]:
    """Generate expected update names, including month boundaries."""
    return [
        stamp.strftime("updates.%Y%m%d.%H%M.gz")
        for stamp in generate_update_timestamps(start, end, interval_minutes)
    ]


def build_ris_file_url(base_url: str, filename: str) -> str:
    """Use each file's date to choose its archive month, not a fixed month."""
    if Path(filename).name != filename or "\\" in filename:
        raise ValueError("Unsafe RIS filename")
    stamp = datetime.strptime(filename.split(".")[1], "%Y%m%d")
    return urljoin(base_url.rstrip("/") + "/", f"{stamp:%Y.%m}/{filename}")


def validate_update_coverage(
    expected: Iterable[str], present: Iterable[Path], entries: dict
) -> dict:
    """Report missing, corrupt, duplicate logical intervals and valid coverage."""
    names = list(expected)
    files = list(present)
    counts = Counter(path.name for path in files)
    available = {path.name: path for path in files}
    missing = [name for name in names if name not in available]
    invalid = [
        name
        for name in names
        if name in available and not existing_valid(available[name], entries.get(name, {}))
    ]
    valid = len(names) - len(missing) - len(invalid)
    return {
        "expected_files": names,
        "present_files": sorted(set(names) & available.keys()),
        "missing_files": missing,
        "invalid_files": invalid,
        "duplicate_logical_intervals": sorted(name for name, count in counts.items() if count > 1),
        "coverage_percentage": 100 * valid / len(names) if names else 100.0,
    }
