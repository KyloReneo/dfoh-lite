"""Opt-in immutable update expansion; cached sources only, no legacy rebasing."""

import importlib
import os
import shutil
import tempfile
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timedelta
from pathlib import Path

import duckdb

from dfoh.config import Config
from dfoh.constants import PIPELINE_VERSION, SCHEMA_VERSION
from dfoh.exceptions import PipelineError
from dfoh.ingestion.downloader import existing_valid
from dfoh.ingestion.manifest import read_json, sha256_file, write_json
from dfoh.ingestion.mrt_parser import MRTParser
from dfoh.ingestion.resume import SourceBatches, parse_sources
from dfoh.ingestion.ripe_ris import build_ris_file_url, generate_update_filenames
from dfoh.preprocessing.candidates import require_disk
from dfoh.preprocessing.edges import build_edges
from dfoh.preprocessing.routes import observation_identifier, path_sequence_identifier
from dfoh.preprocessing.schemas import (
    EDGES,
    REJECTED,
    ROUTES,
    dataset_files,
    iter_rows,
    validate_parquet,
)

OUTPUTS = {"routes_clean": ROUTES, "observed_edges": EDGES, "rejected_paths": REJECTED}
VERSION = "immutable-updates-v1"


def publication_directory(config: Config) -> Path:
    return (config.paths.processed / str(config.run.detection_date)
            / config.run.run_id / "expanded_updates")


def _names(config: Config) -> list[str]:
    ris = config.sources.ripe_ris
    names = generate_update_filenames(ris.updates_start, ris.updates_end)
    if not names or len(names) != len(set(names)) or names != sorted(names):
        raise PipelineError("Missing, duplicate or unordered update intervals")
    return names


def _source_identities(config: Config) -> list[dict]:
    directory = (config.paths.raw / "ripe-ris" / config.sources.ripe_ris.collector
                 / str(config.run.detection_date))
    entries = read_json(directory / "manifest.json").get("files", {})
    result = []
    for name in _names(config):
        path = directory / name
        url = build_ris_file_url(config.sources.ripe_ris.base_url, name)
        if not existing_valid(path, entries.get(name, {}), url):
            raise PipelineError(f"Missing/unverified cached source: {name}; download separately")
        result.append({"path": str(path.resolve()), "sha256": sha256_file(path), "url": url})
    return result


def _parts(path: Path, expected, batch_rows: int) -> list[dict]:
    validate_parquet(path, expected, batch_rows)
    files = dataset_files(path)
    if path.is_symlink() or any(p.is_symlink() for p in files):
        raise PipelineError("Symlink publication parts are not immutable inputs")
    if len({str(p.resolve()) for p in files}) != len(files):
        raise PipelineError("Duplicate publication part")
    return [{"path": str(p.resolve()), "rows": validate_parquet(p, expected, batch_rows),
             "sha256": sha256_file(p)} for p in files]


def _identity(config: Config, parts: dict) -> dict:
    return {"configuration": config.model_dump(mode="json"), "parts": parts}


def _parent(config: Config) -> tuple[dict, dict]:
    """Validate immutable expansions or the existing checksum-backed legacy handoff."""
    expanded = publication_directory(config)
    if expanded.exists():
        marker = validate_publication(expanded, config)
        paths = {name: expanded / name for name in OUTPUTS}
        return paths, {"manifest": str(expanded / "manifest.json"),
                       "sha256": sha256_file(expanded / "manifest.json"), "publication": marker}
    day = str(config.run.detection_date)
    interim = config.paths.interim / day
    state = read_json(interim / "stage_state.json")
    backend = MRTParser(config.parser).backend
    parsed = state.get("parse_routes_" + backend, {})
    sources = _source_identities(config)
    expected_sources = [[s["path"], "update"] for s in sources]
    signature = {"schema_version": SCHEMA_VERSION, "pipeline_version": PIPELINE_VERSION,
                 "config": config.model_dump(mode="json"),
                 "parents": {s["path"]: s["sha256"] for s in sources}}
    if (parsed.get("status") == "pending" or parsed.get("signature") != signature
            or parsed.get("sources") != expected_sources):
        raise PipelineError("Invalid parent parsing checkpoint/configuration/source coverage")
    paths = {name: interim / name for name in OUTPUTS}
    for name in ("routes_clean", "rejected_paths"):
        if parsed.get("checksums", {}).get(name) != sha256_file(paths[name]):
            raise PipelineError("Parent checksum mismatch")
    edge = state.get("edges", {})
    expected_edge_signature = signature | {"parents": {str(paths["routes_clean"]):
                                                        sha256_file(paths["routes_clean"])}}
    if (edge.get("status") == "pending" or edge.get("signature") != expected_edge_signature
            or edge.get("checksums", {}).get("observed_edges") != sha256_file(paths["observed_edges"])):
        raise PipelineError("Invalid parent edge checkpoint")
    ledger_root = interim / config.run.run_id / "source_batches"
    if read_json(ledger_root / "request.json") != {"config": config.model_dump(mode="json"),
                                                  "sources": expected_sources}:
        raise PipelineError("Invalid parent source-set request")
    parent_metrics = {"routes_clean": 0, "rejected_paths": 0}
    for source in sources:
        ledger = SourceBatches(ledger_root, Path(source["path"]), "update", config, backend)
        if ledger.state["status"] != "COMPLETE":
            raise PipelineError("Parent source checkpoint is incomplete")
        for part in ledger.state["parts"]:
            parent_metrics[part["output"]] += part["rows"]
    parts = {n: _parts(p, OUTPUTS[n], config.parser.batch_rows) for n, p in paths.items()}
    for name, count in parent_metrics.items():
        if count != sum(p["rows"] for p in parts[name]):
            raise PipelineError("Parent source/combined row multiplicity mismatch")
    identity = _identity(config, parts)
    checkpoints = [interim / "stage_state.json", ledger_root / "request.json"]
    checkpoints.extend(ledger_root.glob("*/checkpoint.json"))
    identity["checkpoints"] = {str(p.resolve()): sha256_file(p) for p in checkpoints}
    return paths, identity


def _check_compatibility(config: Config, parent: Config) -> None:
    current, old = config.model_dump(mode="json"), parent.model_dump(mode="json")
    current["run"]["run_id"] = old["run"]["run_id"]
    current["sources"]["ripe_ris"]["updates_end"] = old["sources"]["ripe_ris"]["updates_end"]
    if (current != old or config.run.run_id == parent.run.run_id
            or config.sources.ripe_ris.updates_end <= parent.sources.ripe_ris.updates_end
            or config.parser.persist_mrt_records):
        raise PipelineError("Expansion requires a new run ID, same processing/storage settings and longer end")
    names, previous = _names(config), _names(parent)
    if names[:len(previous)] != previous:
        raise PipelineError("Parent must be an exact chronological prefix")


VALIDATION_RESERVE = 8 * 1024**3
VALIDATION_SPILL_LIMIT = 4_000_000_000


@contextmanager
def _validation_connection(
    config: Config, *, memory_limit: str | None = None, telemetry: dict | None = None,
) -> Iterator[duckdb.DuckDBPyConnection]:
    """Owned spill lifetime encloses an explicitly closed validation-only connection.

    The environment override changes resource settings, never publication identities.
    Initial headroom covers the entire bounded spill allowance; a watchdog also
    interrupts queries if another writer consumes the invariant disk reserve.
    """
    memory = memory_limit or os.environ.get("DFOH_UPDATE_VALIDATION_MEMORY_LIMIT", "1GB")
    temporary_root = config.paths.raw.parent / "tmp"
    temporary_root.mkdir(parents=True, exist_ok=True)
    if shutil.disk_usage(temporary_root).free < VALIDATION_RESERVE + VALIDATION_SPILL_LIMIT:
        raise PipelineError("Update validation requires 8GiB reserve plus 4GB spill allowance")
    stats = telemetry if telemetry is not None else {}
    stats.update(memory_limit=memory, threads=1, max_spill_bytes=VALIDATION_SPILL_LIMIT,
                 peak_spill_bytes=0)
    with tempfile.TemporaryDirectory(prefix="dfoh-update-validation-", dir=temporary_root) as temporary:
        spill = Path(temporary)
        stats["spill_directory"] = str(spill)
        connection = None
        watcher = None
        stop = threading.Event()
        disk_errors: list[str] = []

        def sample() -> None:
            try:
                used = sum(p.stat().st_size for p in spill.iterdir() if p.is_file())
                stats["peak_spill_bytes"] = max(stats["peak_spill_bytes"], used)
                if shutil.disk_usage(temporary_root).free < VALIDATION_RESERVE:
                    disk_errors.append("Update validation interrupted: free disk below 8GiB reserve")
            except FileNotFoundError:
                # DuckDB may delete a spill file between enumeration and stat.
                return
            except OSError as exc:
                disk_errors.append(f"Update validation disk monitoring failed: {exc}")

        def watch() -> None:
            while not stop.wait(0.25):
                sample()
                if disk_errors:
                    if connection is not None:
                        connection.interrupt()
                    return

        try:
            connection = duckdb.connect(config={
                "memory_limit": memory, "threads": "1", "temp_directory": str(spill),
                "max_temp_directory_size": "4GB",
            })
            watcher = threading.Thread(target=watch, name="dfoh-validation-disk", daemon=True)
            watcher.start()
            yield connection
            sample()
            if disk_errors:
                raise PipelineError(disk_errors[0])
        except duckdb.Error as exc:
            reason = disk_errors[0] if disk_errors else (
                f"Exact update validation failed (memory_limit={memory}, threads=1, "
                f"spill_limit=4GB): {exc}"
            )
            raise PipelineError(reason) from exc
        finally:
            stop.set()
            if watcher is not None:
                watcher.join()
            if connection is not None:
                try:
                    sample()
                finally:
                    connection.close()
            stats["spill_cleaned"] = False
    stats["spill_cleaned"] = not spill.exists()


def _validate_rows(
    paths: dict, config: Config, sources: list[dict], *,
    memory_limit: str | None = None, telemetry: dict | None = None,
) -> dict:
    """Preserve duplicate observations; reject wrong IDs/provenance and edge multiplicity."""
    by_name = {Path(s["path"]).name: s["sha256"] for s in sources}
    for name in OUTPUTS:
        for row in iter_rows(paths[name], config.parser.batch_rows):
            source = row["source_file"]
            if source not in by_name:
                raise PipelineError("Unexpected source in normalized publication")
            stamp = row["event_time"]
            if (stamp.utcoffset() != timedelta(0)
                    or not config.sources.ripe_ris.updates_start <= stamp < config.sources.ripe_ris.updates_end):
                raise PipelineError("Normalized timestamp outside UTC observation window")
            source_start = datetime.strptime(source, "updates.%Y%m%d.%H%M.gz").replace(tzinfo=stamp.tzinfo)
            if not source_start <= stamp < source_start + timedelta(minutes=5):
                raise PipelineError("Record timestamp contradicts its source interval")
            if row["collector"] != config.sources.ripe_ris.collector:
                raise PipelineError("Collector provenance mismatch")
            if name == "routes_clean":
                if row["source_sha256"] != by_name[source] or row["address_family"] != "ipv4":
                    raise PipelineError("Route source/family mismatch")
                if row["message_type"] == "announcement":
                    path = tuple(row["as_path"] or ())
                    identifier = observation_identifier(row["collector"], row["peer_asn"],
                                                        row["prefix"], stamp, path)
                    if (not path or row["observation_id"] != identifier or row["path_id"] != identifier
                            or row["path_sequence_id"] != path_sequence_identifier(path)):
                        raise PipelineError("Invalid observation/path identity")
                elif row["message_type"] != "withdrawal" or any(
                    row[k] is not None for k in ("as_path", "observation_id", "path_id", "path_sequence_id")
                ):
                    raise PipelineError("Invalid withdrawal identity")
    files = [str(p) for p in dataset_files(paths["routes_clean"])]
    edge_files = [str(p) for p in dataset_files(paths["observed_edges"])]
    with _validation_connection(config, memory_limit=memory_limit, telemetry=telemetry) as c:
        c.read_parquet(files).create_view("routes")
        c.read_parquet(edge_files).create_view("actual")
        # Exact multiset comparison: EXCEPT ALL retains duplicate edge occurrences.
        fields = ",".join("r." + n for n in ["event_time", "event_date", "collector", "peer_asn", "prefix", "origin_asn",
                    "path_id", "observation_id", "path_sequence_id"])
        c.execute(f"""CREATE VIEW expected AS SELECT {fields},
            (hop-1)::USMALLINT hop_index, as_path[hop] left_asn, as_path[hop+1] right_asn,
            least(as_path[hop],as_path[hop+1]) asn_low,
            greatest(as_path[hop],as_path[hop+1]) asn_high,
            as_path[hop]::VARCHAR || '>' || as_path[hop+1]::VARCHAR direction_key,
            hop=len(as_path)-1 is_origin_adjacent, r.source_file
            FROM routes r, unnest(range(1,len(as_path))) t(hop)
            WHERE message_type='announcement' AND as_path[hop]<>as_path[hop+1]""")
        difference = c.execute("SELECT count(*) FROM ((SELECT * FROM expected EXCEPT ALL SELECT * FROM actual) "
                               "UNION ALL (SELECT * FROM actual EXCEPT ALL SELECT * FROM expected))").fetchone()
        if difference is None or difference[0]:
            raise PipelineError("Route/edge multiplicity or provenance mismatch")
        counts = c.execute("SELECT count(observation_id), count(DISTINCT observation_id) FROM routes").fetchone()
        edge_count = c.execute("SELECT count(*) FROM actual").fetchone()
        if counts is None or edge_count is None:
            raise PipelineError("Missing publication accounting")
        total, unique = counts
    return {"announcement_rows": total, "unique_observation_ids": unique,
            "repeated_observation_rows": total - unique, "edge_occurrences": edge_count[0]}


def validate_publication(directory: Path, config: Config) -> dict:
    marker = read_json(directory / "manifest.json")
    if (marker.get("status") != "COMPLETE" or marker.get("version") != VERSION
            or marker.get("schema_version") != SCHEMA_VERSION
            or marker.get("configuration") != config.model_dump(mode="json")):
        raise PipelineError("Incomplete/incompatible expanded publication")
    sources = _source_identities(config)
    if marker.get("sources") != sources:
        raise PipelineError("Expanded source identities changed")
    paths = {n: directory / n for n in OUTPUTS}
    for name, path in paths.items():
        if marker["outputs"][name] != {"sha256": sha256_file(path),
                                      "rows": validate_parquet(path, OUTPUTS[name], config.parser.batch_rows),
                                      "parts": _parts(path, OUTPUTS[name], config.parser.batch_rows)}:
            raise PipelineError("Expanded output identity changed")
    if marker["validation"] != _validate_rows(paths, config, sources):
        raise PipelineError("Expanded row accounting changed")
    return marker


def _validate_pending(directory: Path, config: Config, marker: dict) -> None:
    for name in OUTPUTS:
        path = directory / name
        actual = {"sha256": sha256_file(path),
                  "rows": validate_parquet(path, OUTPUTS[name], config.parser.batch_rows),
                                      "parts": _parts(path, OUTPUTS[name], config.parser.batch_rows)}
        if actual != marker["outputs"][name]:
            raise PipelineError("Interrupted child publication mismatch")
    if _validate_rows({n: directory / n for n in OUTPUTS}, config, marker["sources"]) != marker["validation"]:
        raise PipelineError("Interrupted child row accounting mismatch")


@contextmanager
def _lock(path: Path):
    fcntl = importlib.import_module("fcntl")
    with path.open("a") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


def _link_dataset(destination: Path, entries: list[dict]) -> None:
    destination.mkdir(parents=True, exist_ok=True)
    parts = []
    for index, entry in enumerate(entries):
        source = Path(entry["path"])
        target = destination / f"part-{index:08d}.parquet"
        if target.exists():
            if target.is_symlink() or sha256_file(target) != entry["sha256"]:
                raise PipelineError("Interrupted publication part mismatch")
        else:
            # Never fall back to copies or symlinks; same-filesystem storage is required.
            os.link(source, target)
        if sha256_file(target) != entry["sha256"]:
            raise PipelineError("Source part changed while linking")
        parts.append({"path": target.name, "rows": entry["rows"], "sha256": entry["sha256"]})
    write_json(destination / "_dataset.json", {"schema_version": SCHEMA_VERSION, "parts": parts})


def expand_updates(config: Config, parent: Config) -> dict:
    """Publish a cumulative immutable dataset; never download or modify its parent."""
    _check_compatibility(config, parent)
    sources = _source_identities(config)
    parent_paths, parent_identity = _parent(parent)
    parent_sources = sources[:len(_names(parent))]
    _validate_rows(parent_paths, parent, parent_sources)
    destination = publication_directory(config)
    work = (config.paths.interim / str(config.run.detection_date)
            / config.run.run_id / "expanded_updates")
    if (destination.resolve() == publication_directory(parent).resolve()
            or any(destination.resolve().is_relative_to(p.resolve()) for p in parent_paths.values())):
        raise PipelineError("Parent/child path collision")
    work.mkdir(parents=True, exist_ok=True)
    destination.parent.mkdir(parents=True, exist_ok=True)
    require_disk(work)
    with _lock(work / ".expand.lock"):
        request = {"version": VERSION, "configuration": config.model_dump(mode="json"),
                   "parent": parent_identity, "sources": sources}
        previous = read_json(work / "request.json")
        stage = destination.with_name(".expanded_updates-staging")
        if not previous and (destination.exists() or stage.exists()):
            raise PipelineError("Refusing unowned child publication/staging")
        if previous and previous != request:
            raise PipelineError("Expansion resume fingerprint changed")
        if destination.exists():
            pending = read_json(work / "publication.json")
            if not (destination / "manifest.json").exists() and pending.get("request") == request:
                _validate_pending(destination, config, pending)
                write_json(destination / "manifest.json", pending)
            if read_json(destination / "manifest.json").get("request") != request:
                raise PipelineError("Existing child publication differs")
            return validate_publication(destination, config)
        if not previous:
            write_json(work / "request.json", request)
        entries = {n: _parts(p, OUTPUTS[n], config.parser.batch_rows) for n, p in parent_paths.items()}
        parser = MRTParser(config.parser)
        for source in sources[len(parent_sources):]:
            require_disk(work)
            name = Path(source["path"]).name
            source_root = work / name
            outputs = {n: source_root / n for n in OUTPUTS}
            complete = read_json(source_root / "complete.json")
            if complete:
                if complete["source"] != source:
                    raise PipelineError("Child source identity changed")
                for n, p in outputs.items():
                    if complete["parts"][n] != _parts(p, OUTPUTS[n], config.parser.batch_rows):
                        raise PipelineError("Child source output changed")
            else:
                source_root.mkdir(parents=True, exist_ok=True)
                parse_sources([(Path(source["path"]), "update")], config, parser,
                              source_root / "source_batches", outputs)
                build_edges(outputs["routes_clean"], outputs["observed_edges"], config.parser.batch_rows)
                _validate_rows(outputs, config, [source])
                complete = {"source": source, "parts": {
                    n: _parts(p, OUTPUTS[n], config.parser.batch_rows) for n, p in outputs.items()}}
                write_json(source_root / "complete.json", complete)
            for n in OUTPUTS:
                entries[n].extend(complete["parts"][n])
        stage = destination.with_name(".expanded_updates-staging")
        stage.mkdir(exist_ok=True)
        for n in OUTPUTS:
            _link_dataset(stage / n, entries[n])
        paths = {n: stage / n for n in OUTPUTS}
        validation = _validate_rows(paths, config, sources)
        # Revalidate parent bytes, checkpoints and source identity before publication.
        if _parent(parent)[1] != parent_identity or _source_identities(config) != sources:
            raise PipelineError("Parent or sources changed during expansion")
        marker = {"status": "COMPLETE", "version": VERSION, "schema_version": SCHEMA_VERSION,
                  "configuration": config.model_dump(mode="json"), "request": request,
                  "sources": sources, "validation": validation,
                  "window_start": config.sources.ripe_ris.updates_start.isoformat(),
                  "window_end_exclusive": config.sources.ripe_ris.updates_end.isoformat(),
                  "outputs": {n: {"sha256": sha256_file(stage / n),
                      "rows": sum(e["rows"] for e in entries[n]), "parts": [
                      e | {"path": str(destination / n / Path(e["path"]).name)}
                      for e in _parts(stage / n, OUTPUTS[n], config.parser.batch_rows)]} for n in OUTPUTS}}
        # Rename closed datasets first; COMPLETE manifest is the final publication marker.
        write_json(work / "publication.json", marker)
        stage.rename(destination)
        write_json(destination / "manifest.json", marker)
        return validate_publication(destination, config)
