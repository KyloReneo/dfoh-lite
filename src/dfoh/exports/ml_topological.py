"""Bounded-memory candidate/feature join; never calculate or scale features."""

import csv
import importlib
import json
import math
import os
import sqlite3
import tempfile
from contextlib import closing
from datetime import UTC, datetime, timedelta
from pathlib import Path

from dfoh.config import Config
from dfoh.exceptions import PipelineError
from dfoh.features.dataset import candidate_identifier, validate_feature_dataset
from dfoh.features.topological import FEATURE_NAMES, validate_candidate_pair
from dfoh.graph.builder import validate_topology_publication
from dfoh.ingestion.manifest import read_json, sha256_file, write_json
from dfoh.preprocessing.schemas import CANDIDATE_PATHS, CANDIDATES, iter_rows, validate_parquet

VERSION = "ml-topological-v1"
FILENAME = "ml_topological_candidates.csv"
METADATA = ("candidate_id", "asn_low", "asn_high", "first_seen", "last_seen",
            "observation_count", "unique_peer_count", "unique_prefix_count",
            "distinct_interval_count", "recurrence_status", "origin_adjacent_count")
COLUMNS = (*METADATA, *FEATURE_NAMES)


def _stamp(stamp, config: Config) -> str:
    if (stamp.utcoffset() != timedelta(0)
            or not config.sources.ripe_ris.updates_start <= stamp < config.sources.ripe_ris.updates_end):
        raise PipelineError("Timestamp outside UTC observation window")
    return stamp.astimezone(UTC).isoformat(timespec="microseconds")


def _inputs(candidates: Path, evidence: Path, features: Path, topology: Path, config: Config) -> dict:
    fm = validate_feature_dataset(features)
    tm = validate_topology_publication(topology)
    if fm["configuration"] != config.model_dump(mode="json"):
        raise PipelineError("Feature configuration differs from export configuration")
    paths = {"candidates": candidates, "evidence": evidence, "features": features,
             "feature_manifest": features.with_suffix(".manifest.json"), "topology": topology,
             "topology_manifest": topology.with_suffix(".manifest.json")}
    identities = {n: {"path": str(p.resolve()), "sha256": sha256_file(p)} for n, p in paths.items()}
    if (fm["candidates"]["sha256"] != identities["candidates"]["sha256"]
            or fm["topology"]["sha256"] != identities["topology"]["sha256"]
            or fm["topology"]["manifest_sha256"] != identities["topology_manifest"]["sha256"]):
        raise PipelineError("Feature candidate/topology provenance mismatch")
    marker = candidates.parent / "candidate_manifest.json"
    if marker.exists():
        publication = read_json(marker)
        if (publication.get("status") != "COMPLETE"
                or publication["outputs"][candidates.name]["sha256"] != identities["candidates"]["sha256"]
                or publication["outputs"][evidence.name]["sha256"] != identities["evidence"]["sha256"]):
            raise PipelineError("Candidate/evidence publication mismatch")
        identities["candidate_manifest"] = {"path": str(marker.resolve()), "sha256": sha256_file(marker)}
    return {"inputs": identities, "baseline_identity": tm["sources"],
            "feature_specification": fm["feature_specification"],
            "feature_fallback": fm["missing_value_policy"],
            "configuration": config.model_dump(mode="json"),
            "window_start": config.sources.ripe_ris.updates_start.isoformat(),
            "window_end_exclusive": config.sources.ripe_ris.updates_end.isoformat()}


def _write_csv(connection, path: Path, candidates: Path, evidence: Path, features: Path, config: Config) -> int:
    connection.executescript("""PRAGMA cache_size=-8192; PRAGMA temp_store=FILE;
        CREATE TABLE candidates(low INTEGER, high INTEGER, id TEXT UNIQUE, metadata TEXT,
                                PRIMARY KEY(low,high));
        CREATE TABLE features(low INTEGER, high INTEGER, id TEXT UNIQUE, values_json TEXT,
                              PRIMARY KEY(low,high));
        CREATE TABLE evidence(low INTEGER, high INTEGER, stamp TEXT, interval TEXT,
                              peer INTEGER, prefix TEXT, origin_adjacent INTEGER);
        CREATE INDEX evidence_key ON evidence(low,high);""")
    for row in iter_rows(candidates, config.parser.batch_rows):
        low, high = row["asn_low"], row["asn_high"]
        if validate_candidate_pair(low, high) != (low, high):
            raise PipelineError("Noncanonical candidate edge")
        if (row["pipeline_run_id"] != config.run.run_id or row["detection_date"] != config.run.detection_date
                or row["baseline_snapshot"] != config.sources.caida.snapshot_date
                or row["first_seen"] > row["last_seen"]):
            raise PipelineError("Candidate run/baseline/time mismatch")
        _stamp(row["first_seen"], config)
        _stamp(row["last_seen"], config)
        for name in ("observation_count", "unique_peer_count", "unique_prefix_count", "origin_adjacent_count"):
            if row[name] < 0 or row[name] > row["observation_count"]:
                raise PipelineError("Invalid candidate counts")
        if not row["observation_count"]:
            raise PipelineError("Candidate has no observations")
        identifier = candidate_identifier(config.run.run_id, str(config.run.detection_date), low, high)
        connection.execute("INSERT INTO candidates VALUES (?,?,?,?)", (low, high, identifier,
                           json.dumps(row, default=str)))
    with features.open(newline="", encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            values = [row[n] for n in FEATURE_NAMES]
            if not all(math.isfinite(float(v)) for v in values):
                raise PipelineError("Nonfinite numeric feature")
            connection.execute("INSERT INTO features VALUES (?,?,?,?)", (
                int(row["asn_low"]), int(row["asn_high"]), row["candidate_id"], json.dumps(values)))
    for left, right in (("candidates", "features"), ("features", "candidates")):
        mismatch = connection.execute(f"SELECT count(*) FROM {left} l LEFT JOIN {right} r "
                                      "USING(low,high) WHERE r.id IS NULL OR r.id<>l.id").fetchone()[0]
        if mismatch:
            raise PipelineError("Missing or mismatched candidate/feature keys")
    if connection.execute("SELECT count(*) FROM candidates").fetchone()[0] != connection.execute(
        "SELECT count(*) FROM features").fetchone()[0]:
        raise PipelineError("Missing feature rows")
    for row in iter_rows(evidence, config.parser.batch_rows):
        stamp = _stamp(row["event_time"], config)
        event = row["event_time"]
        interval = event.replace(minute=event.minute // 5 * 5, second=0, microsecond=0).isoformat()
        if (row["pipeline_run_id"] != config.run.run_id or row["collector"] != config.sources.ripe_ris.collector
                or row["detection_date"] != config.run.detection_date
                or not row["source_file"].startswith("updates.")):
            raise PipelineError("Evidence provenance mismatch")
        connection.execute("INSERT INTO evidence VALUES (?,?,?,?,?,?,?)", (
            row["asn_low"], row["asn_high"], stamp, interval, row["peer_asn"], row["prefix"],
            int(row["candidate_at_origin"])))
    if connection.execute("SELECT count(*) FROM evidence e LEFT JOIN candidates c USING(low,high) WHERE c.low IS NULL").fetchone()[0]:
        raise PipelineError("Evidence for unknown candidate")
    connection.execute("""CREATE TABLE support AS SELECT low,high,min(stamp) first_seen,
        max(stamp) last_seen,count(*) observations,count(DISTINCT peer) peers,
        count(DISTINCT prefix) prefixes,count(DISTINCT interval) intervals,
        sum(origin_adjacent) origin_adjacent FROM evidence GROUP BY low,high""")
    connection.execute("CREATE UNIQUE INDEX support_key ON support(low,high)")
    count = 0
    with path.open("x", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        writer.writerow(COLUMNS)
        rows = connection.execute("""SELECT c.id,c.low,c.high,c.metadata,f.values_json,
            s.first_seen,s.last_seen,s.observations,s.peers,s.prefixes,s.intervals,s.origin_adjacent
            FROM candidates c JOIN features f USING(low,high) LEFT JOIN support s USING(low,high)
            ORDER BY c.low,c.high""")
        for identifier, low, high, metadata, values, first, last, obs, peers, prefixes, intervals, origin in rows:
            row = json.loads(metadata)
            expected = (row["first_seen"], row["last_seen"], row["observation_count"],
                        row["unique_peer_count"], row["unique_prefix_count"], row["origin_adjacent_count"])
            # Canonicalize JSON timestamps to the exact UTC precision used for evidence.
            expected = (_stamp(datetime.fromisoformat(expected[0]), config),
                        _stamp(datetime.fromisoformat(expected[1]), config), *expected[2:])
            if (first, last, obs, peers, prefixes, origin) != expected or not intervals:
                raise PipelineError("Candidate/evidence support aggregate mismatch")
            writer.writerow((identifier, low, high, first, last, obs, peers, prefixes, intervals,
                             "one_interval" if intervals == 1 else "repeated_within_window", origin,
                             *json.loads(values)))
            count += 1
        handle.flush()
        os.fsync(handle.fileno())
    return count


def export_ml_topological(candidates: Path, evidence: Path, features: Path, topology: Path,
                          output_directory: Path, config: Config) -> dict:
    """Retry via private staging; refuse changes to any completed publication."""
    output_directory = output_directory.resolve()
    for path in (candidates, evidence, features, features.with_suffix(".manifest.json"),
                 topology, topology.with_suffix(".manifest.json")):
        if output_directory == path.resolve() or output_directory.is_relative_to(path.resolve()):
            raise PipelineError("ML output/input path collision")
    validate_parquet(candidates, CANDIDATES, config.parser.batch_rows)
    validate_parquet(evidence, CANDIDATE_PATHS, config.parser.batch_rows)
    identity = _inputs(candidates, evidence, features, topology, config)
    output_directory.mkdir(parents=True, exist_ok=True)
    # Both platforms release the nonblocking exclusive lock on file close.
    with (output_directory / ".export.lock").open("a+b") as lock:
        if os.name == "nt":
            msvcrt = importlib.import_module("msvcrt")
            lock.seek(0)
            msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            fcntl = importlib.import_module("fcntl")
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        try:
            return _publish(candidates, evidence, features, topology, output_directory, config, identity)
        except sqlite3.IntegrityError as exc:
            raise PipelineError("Duplicate candidate or feature keys") from exc


def validate_ml_csv(path: Path, config: Config) -> int:
    """Validate the standalone 29-column handoff without loading all rows."""
    previous = None
    count = 0
    with path.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames != list(COLUMNS):
            raise PipelineError("ML CSV schema/order mismatch")
        for row in reader:
            try:
                low, high = int(row["asn_low"]), int(row["asn_high"])
                if (len(row) != 29 or validate_candidate_pair(low, high) != (low, high)
                        or (previous is not None and (low, high) <= previous)
                        or row["candidate_id"] != candidate_identifier(
                            config.run.run_id, str(config.run.detection_date), low, high)):
                    raise ValueError("Invalid candidate identity/order")
                first, last = datetime.fromisoformat(row["first_seen"]), datetime.fromisoformat(row["last_seen"])
                _stamp(first, config)
                _stamp(last, config)
                observations = int(row["observation_count"])
                intervals = int(row["distinct_interval_count"])
                if (first > last or observations < 1 or not 1 <= intervals <= observations
                        or any(not 0 <= int(row[n]) <= observations for n in (
                            "unique_peer_count", "unique_prefix_count", "origin_adjacent_count"))
                        or row["recurrence_status"] != (
                            "one_interval" if intervals == 1 else "repeated_within_window")
                        or not all(math.isfinite(float(row[n])) for n in FEATURE_NAMES)):
                    raise ValueError("Invalid counts, timestamps or features")
            except (TypeError, ValueError, KeyError) as exc:
                raise PipelineError("Invalid ML CSV row") from exc
            previous = (low, high)
            count += 1
    return count


def _publish(candidates, evidence, features, topology, output_directory, config, identity):
    destination = output_directory / FILENAME
    marker = destination.with_suffix(".manifest.json")
    request = {"exporter_version": VERSION, **identity}
    existing = read_json(marker)
    if existing:
        if (existing.get("status") != "COMPLETE" or existing.get("request") != request
                or existing.get("columns") != list(COLUMNS)
                or existing.get("sha256") != sha256_file(destination)
                or existing.get("size_bytes") != destination.stat().st_size
                or existing.get("row_count") != validate_ml_csv(destination, config)):
            raise PipelineError("Completed ML export differs; refusing overwrite")
        return existing
    owner = output_directory / ".request.json"
    previous = read_json(owner)
    if previous and previous != request:
        raise PipelineError("ML export retry fingerprint changed")
    if destination.exists() and not previous:
        raise PipelineError("Unowned ML CSV exists; refusing overwrite")
    if not previous:
        write_json(owner, request)
    with tempfile.TemporaryDirectory(prefix=".ml-export-", dir=output_directory) as temporary:
        stage = Path(temporary)
        with closing(sqlite3.connect(stage / "join.sqlite")) as connection, connection:
            count = _write_csv(connection, stage / FILENAME, candidates, evidence, features, config)
        if _inputs(candidates, evidence, features, topology, config) != identity:
            raise PipelineError("ML export inputs changed during processing")
        if validate_ml_csv(stage / FILENAME, config) != count:
            raise PipelineError("ML CSV row count mismatch")
        digest = sha256_file(stage / FILENAME)
        if destination.exists():
            if sha256_file(destination) != digest:
                raise PipelineError("Interrupted CSV differs; refusing overwrite")
        else:
            (stage / FILENAME).replace(destination)
        schema = {name: ("float64" if name in FEATURE_NAMES else "uint64" if name in (
            "asn_low", "asn_high", "observation_count", "unique_peer_count", "unique_prefix_count",
            "distinct_interval_count", "origin_adjacent_count") else "UTC timestamp" if name in (
            "first_seen", "last_seen") else "string") for name in COLUMNS}
        result = {"status": "COMPLETE", "request": request, "columns": list(COLUMNS),
                  "schema": schema, "row_count": count, "sha256": digest,
                  "size_bytes": destination.stat().st_size, "output": FILENAME,
                  "labels": None, "scaling": None}
        write_json(marker, result)
        return result
