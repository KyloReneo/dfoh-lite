"""Synthetic-only immutable expansion, no network/native MRT processing."""

import gzip
from datetime import datetime, timedelta
from pathlib import Path

import duckdb
import pyarrow as pa
import pytest
from typer.testing import CliRunner

from dfoh.cli import app
from dfoh.config import load_config
from dfoh.exceptions import PipelineError
from dfoh.ingestion import expanded_updates as expansion
from dfoh.ingestion.manifest import read_json, sha256_file, write_json
from dfoh.ingestion.mrt_parser import MRTParser
from dfoh.ingestion.pipeline import Pipeline
from dfoh.ingestion.ripe_ris import build_ris_file_url, generate_update_filenames
from dfoh.models import MRTRecord
from dfoh.preprocessing.schemas import EDGES, ROUTES, dataset_files, validate_parquet


def hashes(root):
    return {str(p): p.read_bytes() for p in root.rglob("*") if p.is_file()}


@pytest.fixture
def prepared(config, monkeypatch):
    config.parser.backend = "python"
    config.parser.persist_mrt_records = False
    config.sources.ripe_ris.updates_end = config.sources.ripe_ris.updates_start + timedelta(minutes=10)
    child = config.model_copy(deep=True)
    child.run.run_id = "expanded-v1"
    child.sources.ripe_ris.updates_end += timedelta(minutes=10)
    calls = []

    def records(self, source, collector, record_type, skip=0):
        calls.append((source.name, skip))
        stamp = datetime.strptime(source.name, "updates.%Y%m%d.%H%M.gz").replace(
            tzinfo=config.sources.ripe_ris.updates_start.tzinfo)
        # Two identical observations are legitimate multiplicity, not deduplicated IDs.
        for index in range(skip, 3):
            yield MRTRecord.model_validate(dict(event_time=stamp + timedelta(seconds=index // 2),
                collector=collector, record_type=record_type, message_type="announcement",
                peer_asn=1, prefix="192.0.2.0/24", as_path_raw="1 2 3", source_file=source.name))

    monkeypatch.setattr(MRTParser, "records", records)
    directory = child.paths.raw / "ripe-ris/rrc00/2024-04-15"
    directory.mkdir(parents=True)
    entries = {}
    for name in generate_update_filenames(child.sources.ripe_ris.updates_start,
                                          child.sources.ripe_ris.updates_end):
        p = directory / name
        p.write_bytes(gzip.compress(b"synthetic records decoded by fixture"))
        entries[name] = {"byte_size": p.stat().st_size, "sha256": sha256_file(p),
                         "original_url": build_ris_file_url(child.sources.ripe_ris.base_url, name)}
    write_json(directory / "manifest.json", {"files": entries})
    pipeline = Pipeline(config)
    pipeline.parse_updates()
    pipeline.edges()
    calls.clear()
    return config, child, calls


def test_success_reuses_parent_multiplicity(prepared):
    parent, child, calls = prepared
    before = hashes(parent.paths.interim / "2024-04-15")
    result = expansion.expand_updates(child, parent)
    assert result["status"] == "COMPLETE"
    assert [name for name, _ in calls] == ["updates.20240415.0010.gz", "updates.20240415.0015.gz"]
    out = expansion.publication_directory(child)
    assert validate_parquet(out / "routes_clean", ROUTES) == 12
    assert validate_parquet(out / "observed_edges", EDGES) == 24
    assert result["validation"]["repeated_observation_rows"] == 4
    original = dataset_files(parent.paths.interim / "2024-04-15/routes_clean")[0]
    linked = dataset_files(out / "routes_clean")[0]
    assert original.stat().st_ino == linked.stat().st_ino
    assert all(Path(path).read_bytes() == value for path, value in before.items())
    calls.clear()
    assert expansion.expand_updates(child, parent) == result
    assert calls == []


def test_interruption_resumes_missing_only(prepared, monkeypatch):
    parent, child, calls = prepared
    original = MRTParser.records
    failed = False

    def interrupted(self, source, collector, record_type, skip=0):
        nonlocal failed
        if source.name.endswith("0015.gz") and not failed:
            failed = True
            stream = original(self, source, collector, record_type, skip)
            yield next(stream)
            yield next(stream)
            raise KeyboardInterrupt("synthetic interruption")
        yield from original(self, source, collector, record_type, skip)

    monkeypatch.setattr(MRTParser, "records", interrupted)
    before = hashes(parent.paths.interim / "2024-04-15")
    with pytest.raises(KeyboardInterrupt):
        expansion.expand_updates(child, parent)
    assert not (expansion.publication_directory(child) / "manifest.json").exists()
    calls.clear()
    assert expansion.expand_updates(child, parent)["status"] == "COMPLETE"
    assert calls == [("updates.20240415.0015.gz", 2)]
    assert all(Path(path).read_bytes() == value for path, value in before.items())


def test_invalid_parent_rejected(prepared):
    parent, child, calls = prepared
    p = parent.paths.interim / "2024-04-15/stage_state.json"
    state = read_json(p)
    state["edges"]["checksums"]["observed_edges"] = "bad"
    write_json(p, state)
    with pytest.raises(PipelineError, match="parent edge"):
        expansion.expand_updates(child, parent)
    assert calls == []


def test_duplicate_interval_rejected(prepared, monkeypatch):
    parent, child, calls = prepared
    names = expansion._names(child)
    monkeypatch.setattr(expansion, "generate_update_filenames", lambda *a: names + [names[-1]])
    with pytest.raises(PipelineError, match="duplicate"):
        expansion.expand_updates(child, parent)
    assert calls == []


def test_missing_raw_rejected_without_processing(prepared):
    parent, child, calls = prepared
    (child.paths.raw / "ripe-ris/rrc00/2024-04-15/updates.20240415.0015.gz").unlink()
    with pytest.raises(PipelineError, match="Missing/unverified"):
        expansion.expand_updates(child, parent)
    assert calls == []


def test_resume_after_rename_before_manifest(prepared, monkeypatch):
    parent, child, calls = prepared
    real_write = expansion.write_json
    out = expansion.publication_directory(child)

    def fail_marker(path, value):
        if path == out / "manifest.json":
            raise OSError("publication interrupted")
        return real_write(path, value)

    monkeypatch.setattr(expansion, "write_json", fail_marker)
    with pytest.raises(OSError, match="interrupted"):
        expansion.expand_updates(child, parent)
    assert out.exists() and not (out / "manifest.json").exists()
    calls.clear()
    monkeypatch.setattr(expansion, "write_json", real_write)
    assert expansion.expand_updates(child, parent)["status"] == "COMPLETE"
    assert calls == []


def test_progressive_expansion(prepared):
    parent, child, calls = prepared
    expansion.expand_updates(child, parent)
    grandchild = child.model_copy(deep=True)
    grandchild.run.run_id = "expanded-v2"
    grandchild.sources.ripe_ris.updates_end += timedelta(minutes=5)
    directory = child.paths.raw / "ripe-ris/rrc00/2024-04-15"
    p = directory / "updates.20240415.0020.gz"
    p.write_bytes(gzip.compress(b"synthetic"))
    raw = read_json(directory / "manifest.json")
    raw["files"][p.name] = {"sha256": sha256_file(p), "byte_size": p.stat().st_size,
        "original_url": build_ris_file_url(child.sources.ripe_ris.base_url, p.name)}
    write_json(directory / "manifest.json", raw)
    calls.clear()
    assert expansion.expand_updates(grandchild, child)["status"] == "COMPLETE"
    assert calls == [(p.name, 0)]


def test_external_root_and_cli(tmp_path, monkeypatch):
    monkeypatch.setenv("DFOH_DATA_ROOT", str(tmp_path))
    parent = load_config(Path("configs/server.yaml"))
    child = parent.model_copy(deep=True)
    child.run.run_id = "server-2h-v1"
    child.sources.ripe_ris.updates_end += timedelta(minutes=90)
    assert expansion.publication_directory(child).is_relative_to(tmp_path / "processed")
    assert child.paths.raw == parent.paths.raw == tmp_path / "raw"
    before = parent.model_dump(mode="json")
    expansion._check_compatibility(child, parent)
    assert parent.model_dump(mode="json") == before
    result = CliRunner().invoke(app, ["expand-updates", "--help"])
    assert result.exit_code == 0 and "--parent-config" in result.stdout


def test_six_to_24_sources(prepared):
    parent, _, calls = prepared
    # Build a synthetic six-file legacy parent, then expand to 24 cached sources.
    parent.run.run_id = "six-parent"
    parent.sources.ripe_ris.updates_end = parent.sources.ripe_ris.updates_start + timedelta(minutes=30)
    child = parent.model_copy(deep=True)
    child.run.run_id = "two-hours"
    child.sources.ripe_ris.updates_end = child.sources.ripe_ris.updates_start + timedelta(hours=2)
    directory = child.paths.raw / "ripe-ris/rrc00/2024-04-15"
    raw = read_json(directory / "manifest.json")
    names = generate_update_filenames(child.sources.ripe_ris.updates_start, child.sources.ripe_ris.updates_end)
    for name in names:
        p = directory / name
        if not p.exists():
            p.write_bytes(gzip.compress(b"synthetic"))
        raw["files"][name] = {"byte_size": p.stat().st_size, "sha256": sha256_file(p),
            "original_url": build_ris_file_url(child.sources.ripe_ris.base_url, name)}
    write_json(directory / "manifest.json", raw)
    pipeline = Pipeline(parent)
    pipeline.parse_updates()
    pipeline.edges()
    before = hashes(parent.paths.interim / "2024-04-15")
    calls.clear()
    result = expansion.expand_updates(child, parent)
    assert len(result["sources"]) == 24
    assert [name for name, _ in calls] == names[6:]
    assert result["outputs"]["routes_clean"]["rows"] == 72
    assert result["outputs"]["observed_edges"]["rows"] == 144
    assert all(Path(path).read_bytes() == value for path, value in before.items())


def test_child_tamper_rejected(prepared):
    parent, child, calls = prepared
    expansion.expand_updates(child, parent)
    out = expansion.publication_directory(child)
    # Tamper a new-source part only, never a hard-linked parent part.
    p = dataset_files(out / "routes_clean")[-1]
    p.write_bytes(b"corrupt")
    calls.clear()
    with pytest.raises((PipelineError, pa.ArrowInvalid)):
        expansion.expand_updates(child, parent)
    assert not calls


def test_no_partial_success_on_link_failure(prepared, monkeypatch):
    parent, child, calls = prepared
    original = expansion.os.link
    def fail_link(*args, **kwargs):
        raise OSError("cross-device link")
    monkeypatch.setattr(expansion.os, "link", fail_link)
    with pytest.raises(OSError, match="cross-device"):
        expansion.expand_updates(child, parent)
    assert not (expansion.publication_directory(child) / "manifest.json").exists()
    calls.clear()
    monkeypatch.setattr(expansion.os, "link", original)
    assert expansion.expand_updates(child, parent)["status"] == "COMPLETE"
    assert calls == []


def test_exact_duplicate_multiplicity_and_missing_duplicate(prepared):
    import pyarrow.parquet as pq

    from dfoh.preprocessing.schemas import iter_rows, write_rows

    parent, _, _ = prepared
    paths, identity = expansion._parent(parent)
    before = hashes(parent.paths.interim / "2024-04-15")
    sources = expansion._source_identities(parent)
    result = expansion._validate_rows(paths, parent, sources)
    assert result["repeated_observation_rows"] == 2
    assert result["edge_occurrences"] == 12
    # Separate synthetic edge copy: removing one identical occurrence must fail.
    bad = parent.paths.raw.parent / "missing-edge.parquet"
    rows = list(iter_rows(paths["observed_edges"]))
    write_rows(bad, rows[1:], EDGES)
    assert pq.read_table(bad).num_rows == 11
    with pytest.raises(PipelineError, match="multiplicity"):
        expansion._validate_rows(paths | {"observed_edges": bad}, parent, sources)
    assert all(Path(path).read_bytes() == value for path, value in before.items())
    assert expansion._parent(parent)[1] == identity
    assert not list((parent.paths.raw.parent / "tmp").glob("dfoh-update-validation-*"))


def test_validation_connection_settings_and_unique_cleanup(config, monkeypatch):
    monkeypatch.setenv("DFOH_UPDATE_VALIDATION_MEMORY_LIMIT", "64MB")
    telemetry = {}
    with expansion._validation_connection(config, telemetry=telemetry) as connection:
        settings = connection.execute("SELECT current_setting('memory_limit'), current_setting('threads'), "
                                      "current_setting('max_temp_directory_size'), "
                                      "current_setting('temp_directory')").fetchone()
        assert settings[0] == "61.0 MiB"
        assert settings[1] == 1
        assert settings[2] == "3.7 GiB"
        first = Path(settings[3])
        assert first.parent == config.paths.raw.parent / "tmp"
        assert first.is_dir()
    assert not first.exists()
    with expansion._validation_connection(config) as connection:
        second = Path(connection.execute("SELECT current_setting('temp_directory')").fetchone()[0])
        assert second != first
    assert not second.exists()


def test_validation_forced_spill_exact_multiset(config):
    telemetry = {}
    with expansion._validation_connection(config, memory_limit="32MB", telemetry=telemetry) as connection:
        # External sort must exceed its memory budget; duplicated values remain duplicated.
        connection.execute("CREATE TABLE sorted AS SELECT i//2 k, repeat(md5(i::VARCHAR),4) payload "
                           "FROM range(400000) t(i) ORDER BY payload")
        usage = connection.execute("SELECT coalesce(sum(size),0) FROM duckdb_temporary_files()").fetchone()[0]
        assert usage > 0
        mismatch = connection.execute("SELECT count(*) FROM ("
            "(SELECT k FROM sorted EXCEPT ALL SELECT i//2 k FROM range(400000) t(i)) UNION ALL "
            "(SELECT i//2 k FROM range(400000) t(i) EXCEPT ALL SELECT k FROM sorted))").fetchone()[0]
        assert mismatch == 0
        telemetry["peak_spill_bytes"] = max(telemetry["peak_spill_bytes"], usage)
    assert telemetry["peak_spill_bytes"] > 0
    assert not Path(telemetry["spill_directory"]).exists()


def test_validation_resource_failure_cleanup(config):
    telemetry = {}
    with pytest.raises(PipelineError, match="memory_limit=1MB.*spill_limit=4GB"):
        with expansion._validation_connection(config, memory_limit="1MB", telemetry=telemetry) as connection:
            connection.execute("SELECT count(*) FROM (SELECT i, repeat(md5(i::VARCHAR),4) p "
                               "FROM range(100000) t(i) ORDER BY p)").fetchone()
    assert not Path(telemetry["spill_directory"]).exists()


def test_validation_controlled_failure_closes_before_cleanup(config):
    telemetry = {}
    with pytest.raises(RuntimeError, match="injected"):
        with expansion._validation_connection(config, telemetry=telemetry) as connection:
            connection.execute("CREATE TABLE sample AS SELECT 1")
            raise RuntimeError("injected")
    assert not Path(telemetry["spill_directory"]).exists()
    with pytest.raises(duckdb.ConnectionException, match="closed"):
        connection.execute("SELECT 1")


def test_validation_disk_reserve_guard(config, monkeypatch):
    from types import SimpleNamespace

    monkeypatch.setattr(expansion.shutil, "disk_usage", lambda p: SimpleNamespace(free=8 * 1024**3))
    with pytest.raises(PipelineError, match="reserve plus 4GB"):
        with expansion._validation_connection(config):
            pytest.fail("must not open validation connection")


def test_validation_spill_limit_failure_cleanup(config):
    telemetry = {}
    with pytest.raises(PipelineError, match="spill_limit=4GB"):
        with expansion._validation_connection(config, memory_limit="32MB", telemetry=telemetry) as connection:
            # Lower only this synthetic connection quota to exercise exhaustion cheaply.
            connection.execute("SET max_temp_directory_size = 1000000")
            connection.execute("CREATE TABLE sorted AS SELECT i, repeat(md5(i::VARCHAR),4) p "
                               "FROM range(400000) t(i) ORDER BY p")
    assert not Path(telemetry["spill_directory"]).exists()


def test_validation_reserve_drop_is_failure(config, monkeypatch):
    import time
    from types import SimpleNamespace

    calls = []
    def free_disk(path):
        calls.append(path)
        return SimpleNamespace(free=20 * 1024**3 if len(calls) == 1 else 7 * 1024**3)
    monkeypatch.setattr(expansion.shutil, "disk_usage", free_disk)
    telemetry = {}
    with pytest.raises(PipelineError, match="below 8GiB"):
        with expansion._validation_connection(config, telemetry=telemetry):
            time.sleep(0.4)
    assert len(calls) > 1
    assert not Path(telemetry["spill_directory"]).exists()
