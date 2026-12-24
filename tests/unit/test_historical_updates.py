"""Offline historical ingestion with actual compressed-source verification."""

import gzip
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace

import pyarrow.parquet as pq
import pytest

from dfoh.config import Config
from dfoh.exceptions import PipelineError
from dfoh.ingestion import historical_updates as history
from dfoh.ingestion.manifest import read_json, sha256_file, write_json
from dfoh.ingestion.ripe_ris import generate_update_filenames
from dfoh.models import MRTRecord


def cache_source(path, url, data=b"synthetic archive"):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(gzip.compress(data))
    manifest = read_json(path.parent / "manifest.json")
    manifest.setdefault("files", {})[path.name] = {
        "original_url": url, "byte_size": path.stat().st_size, "sha256": sha256_file(path),
    }
    write_json(path.parent / "manifest.json", manifest)


def prepare_history(config, monkeypatch, rows=None):
    """Use verified gzip cache files; replace only external download and decoding."""
    config.parser.backend = "python"
    start, end = history.historical_window(config)
    first = generate_update_filenames(start, end)[0]
    records = rows if rows is not None else [
        dict(event_time=start, as_path_raw="2 3 4"),
        dict(event_time=end - timedelta(microseconds=1), as_path_raw="2 3 4"),
    ]

    class Downloader:
        def __init__(self, _):
            self.entries = {}
            self.directory = history.historical_directory(config)
            self.session = SimpleNamespace(close=self.close)

        def close(self):
            write_json(self.directory / "manifest.json", {"files": self.entries})

        def download(self, url, path, force=False):
            path.write_bytes(gzip.compress(b"synthetic archive"))
            self.entries[path.name] = {
                "original_url": url, "byte_size": path.stat().st_size,
                "sha256": sha256_file(path),
            }

    class Parser:
        def __init__(self, _):
            pass

        def records(self, source, collector, record_type):
            if source.name == first:
                for row in records:
                    yield MRTRecord.model_validate(dict(
                        event_time=start, collector=collector, record_type=record_type,
                        message_type="announcement", peer_asn=1, prefix="192.0.2.0/24",
                        source_file=source.name, as_path_raw="2 3 4",
                    ) | row)

    monkeypatch.setattr(history, "Downloader", Downloader)
    monkeypatch.setattr(history, "MRTParser", Parser)
    return history.build_historical_updates(config)


def test_ingestion_boundaries_and_isolation(config, monkeypatch):
    start, end = history.historical_window(config)
    tick = timedelta(microseconds=1)
    rows = [dict(event_time=t, as_path_raw="2 3 4")
            for t in (start - tick, start, end - tick, end, end + tick)]
    result = prepare_history(config, monkeypatch, rows)
    out = history.historical_output_directory(config)
    assert result["status"] == "COMPLETE"
    assert result["metrics"]["out_of_interval_records"] == 3
    assert result["outputs"]["routes"]["rows"] == 2
    assert result["outputs"]["edges"]["rows"] == 4
    assert result["coverage"]["coverage_percentage"] == 100
    assert len(result["sources"]) == 288
    assert [r["event_time"] for r in pq.read_table(out / "historical_routes.parquet").to_pylist()] == [
        start, end - tick,
    ]
    assert not (config.paths.raw / "ripe-ris/rrc00" / str(config.run.detection_date)).exists()
    assert not (config.paths.processed / str(config.run.detection_date) / "new_link_candidates.parquet").exists()
    before = {p: sha256_file(p) for p in out.iterdir()}
    with pytest.raises(PipelineError, match="overwrite"):
        history.build_historical_updates(config)
    assert before == {p: sha256_file(p) for p in out.iterdir()}


@pytest.mark.parametrize("date,start,end,rib", [
    ("2024-05-01", "2024-05-01T00:05:00Z", "2024-05-01T00:10:00Z", "bview.20240501.0000.gz"),
    ("2025-01-01", "2025-01-01T00:05:00Z", "2025-01-01T00:10:00Z", "bview.20250101.0000.gz"),
])
def test_month_year_and_intraday_identity(config, date, start, end, rib):
    data = config.model_dump(mode="json")
    data["run"]["detection_date"] = date
    data["sources"]["ripe_ris"].update(updates_start=start, updates_end=end, rib_file=rib)
    cfg = Config.model_validate(data)
    lower, upper = history.historical_window(cfg)
    names = generate_update_filenames(lower, upper)
    assert names[0] == lower.strftime("updates.%Y%m%d.%H%M.gz")
    assert names[-1] == (upper - timedelta(minutes=5)).strftime("updates.%Y%m%d.%H%M.gz")
    assert len(names) == 288
    assert "T000500Z" in str(history.historical_directory(cfg))


@pytest.mark.parametrize("backend,days", [("jsonl", 1), ("python", 0)])
def test_disabled_and_fixture_backend_fail_before_writes(config, backend, days):
    config.parser.backend = backend
    config.sources.ripe_ris.historical_update_days = days
    with pytest.raises(PipelineError):
        history.build_historical_updates(config)
    assert not config.paths.raw.exists()
    assert not config.paths.processed.exists()


def test_download_failure_is_fatal(config, monkeypatch):
    config.parser.backend = "python"
    closed = []

    class Downloader:
        def __init__(self, _):
            self.session = SimpleNamespace(close=lambda: closed.append(True))

        def download(self, *args):
            raise OSError("download failed")

    monkeypatch.setattr(history, "Downloader", Downloader)
    with pytest.raises(OSError, match="download failed"):
        history.build_historical_updates(config)
    assert closed == [True]
    assert not history.historical_output_directory(config).exists()


def test_parser_failure_leaves_no_completion(config, monkeypatch):
    with pytest.raises(ValueError):
        prepare_history(config, monkeypatch, [dict(event_time="2024-04-14T00:00:00")])
    assert not (history.historical_output_directory(config) / "historical_updates_manifest.json").exists()


def test_wrong_collector_and_invalid_timestamp_settings(config):
    config.sources.ripe_ris.collector = "rrc01"
    with pytest.raises(PipelineError, match="collector"):
        history.historical_window(config)
    config.sources.ripe_ris.collector = "rrc00"
    config.sources.ripe_ris.updates_start = config.sources.ripe_ris.updates_start.replace(tzinfo=None)
    with pytest.raises(ValueError):
        history.historical_window(config)


def test_empty_history_is_a_valid_completed_dataset(config, monkeypatch):
    result = prepare_history(config, monkeypatch, [])
    assert result["outputs"]["routes"]["rows"] == result["outputs"]["edges"]["rows"] == 0


def test_rejections_and_withdrawals(config, monkeypatch):
    result = prepare_history(config, monkeypatch, [
        dict(as_path_raw="2 {3,4}"), dict(as_path_raw=None, message_type="withdrawal"),
    ])
    assert result["outputs"]["rejected"]["rows"] == 1
    assert result["outputs"]["routes"]["rows"] == 1
    assert result["outputs"]["edges"]["rows"] == 0


def test_incomplete_coverage_policy(config, monkeypatch):
    original = history.validate_update_coverage

    def incomplete(expected, present, entries):
        # Simulate a cache file becoming unavailable before the coverage check.
        path = history.historical_directory(config) / expected[-1]
        path.unlink()
        return original(expected, history.historical_directory(config).glob("updates.*.gz"), entries)

    monkeypatch.setattr(history, "validate_update_coverage", incomplete)
    with pytest.raises(PipelineError, match="coverage"):
        prepare_history(config, monkeypatch)
    config.sources.ripe_ris.allow_incomplete_coverage = True
    result = prepare_history(config, monkeypatch)
    assert result["allow_incomplete_coverage"]
    assert result["coverage"]["coverage_percentage"] < 100
    assert len(result["sources"]) == 287


@pytest.mark.parametrize("overlap", ["historical_raw", "detection_raw"])
def test_overlapping_paths_rejected(config, overlap):
    config.parser.backend = "python"
    config.paths.processed = (
        history.historical_directory(config) if overlap == "historical_raw"
        else config.paths.raw / "ripe-ris" / config.sources.ripe_ris.collector
    )
    with pytest.raises(PipelineError, match="overlap"):
        history.build_historical_updates(config)
    assert not config.paths.raw.exists()


def test_tampered_cached_source(config, monkeypatch):
    result = prepare_history(config, monkeypatch)
    source = result["sources"][0]
    path = Path(source["path"])
    path.write_bytes(b"tampered")
    with pytest.raises(PipelineError, match="Unverified"):
        history.verified_source(path, source["url"])
