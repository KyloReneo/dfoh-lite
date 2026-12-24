"""Validated candidate-to-row CSV publication for the independent DFOH feature stage."""

import csv
import math
import os
import platform
import subprocess
import tempfile
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path

from dfoh.config import Config
from dfoh.exceptions import PipelineError
from dfoh.features.topological import (
    FEATURE_NAMES,
    FEATURE_VERSION,
    REFERENCE_COMMIT,
    FeatureComputer,
    TopologyGraph,
    validate_candidate_pair,
)
from dfoh.graph.builder import validate_topology_publication
from dfoh.ingestion.manifest import read_json, sha256_file, write_json
from dfoh.preprocessing.schemas import CANDIDATES, iter_rows, validate_parquet

CSV_COLUMNS = ("candidate_id", "asn_low", "asn_high", *FEATURE_NAMES)


def _candidate_time_windows(path: Path, config: Config) -> list[tuple[datetime, datetime]]:
    """Default update-only; extra event windows require bound source provenance.

    candidate_time_provenance.json: COMPLETE, candidate_sha256, source_run_id,
    sources=[{record_type, source_sha256, window_start, window_end_exclusive,
    snapshot_time (RIB only)}]. RIB event bounds are explicit, not inferred from
    the eight-hour snapshot-selection limit (RIB attribute times can be older).
    """
    ris = config.sources.ripe_ris
    windows = [(ris.updates_start, ris.updates_end)]
    marker = path.parent / "candidate_time_provenance.json"
    if not marker.exists():
        return windows
    provenance = read_json(marker)
    try:
        if (provenance.get("status") != "COMPLETE"
                or provenance["candidate_sha256"] != sha256_file(path)
                or provenance["source_run_id"] != config.run.run_id
                or not isinstance(provenance["sources"], list) or not provenance["sources"]):
            raise ValueError("Invalid candidate time provenance identity")
        # These existing publications explicitly derive candidates from Updates.
        update_only = (path.parent / "known_topology.manifest.json").exists() or (
            path.parent / "candidate_manifest.json").exists()
        for source in provenance["sources"]:
            lower = datetime.fromisoformat(source["window_start"])
            upper = datetime.fromisoformat(source["window_end_exclusive"])
            digest = source["source_sha256"]
            if (lower.utcoffset() != timedelta(0) or upper.utcoffset() != timedelta(0)
                    or lower >= upper or not isinstance(digest, str) or len(digest) != 64
                    or any(c not in "0123456789abcdef" for c in digest)):
                raise ValueError("Invalid source event bounds/hash")
            kind = source["record_type"]
            if kind == "update":
                if (lower, upper) != windows[0]:
                    raise ValueError("Update bounds differ from configured interval")
            elif kind == "historical_update" and not update_only:
                if (ris.historical_update_days <= 0 or lower != ris.updates_start - timedelta(
                        days=ris.historical_update_days) or upper != ris.updates_start):
                    raise ValueError("Historical source window differs from configured history")
                windows.append((lower, upper))
            elif kind == "rib" and not update_only:
                snapshot = datetime.fromisoformat(source["snapshot_time"])
                if (snapshot.utcoffset() != timedelta(0)
                        or not ris.updates_start - timedelta(hours=8) <= snapshot <= ris.updates_start
                        or upper > snapshot + timedelta(microseconds=1)):
                    raise ValueError("RIB snapshot/event window is incompatible")
                windows.append((lower, upper))
            else:
                raise ValueError("Unsupported or contradictory candidate observation provenance")
    except (KeyError, TypeError, ValueError) as exc:
        raise PipelineError("Invalid candidate timestamp provenance") from exc
    return windows


def candidate_identifier(run_id: str, day: str, low: int, high: int) -> str:
    """CANDIDATES has no candidate_id; retain a stable run/date/pair identity."""
    return f"{run_id}:{day}:{low}-{high}"


def _input_identity(path: Path) -> dict:
    marker = path / "_dataset.json" if path.is_dir() else None
    return {
        "path": str(path.resolve()), "sha256": sha256_file(path),
        "partition_manifest_sha256": sha256_file(marker) if marker else None,
    }


def _candidate_publications(path: Path, digest: str, rows: int) -> dict:
    """Honor existing publication hashes when present; no candidate regeneration."""
    identities = {}
    for name in ("known_topology.manifest.json", "candidate_manifest.json", "dataset_manifest.json",
                 "candidate_time_provenance.json"):
        marker = path.parent / name
        if not marker.exists():
            continue
        manifest = read_json(marker)
        if name == "known_topology.manifest.json":
            valid = manifest.get("candidate_sha256") == digest
        elif name == "candidate_manifest.json":
            entry = manifest.get("outputs", {}).get("new_link_candidates.parquet", {})
            valid = (manifest.get("status") == "COMPLETE"
                     and entry.get("sha256") == digest and entry.get("rows") == rows)
        elif name == "candidate_time_provenance.json":
            valid = manifest.get("status") == "COMPLETE" and manifest.get("candidate_sha256") == digest
        else:
            entries = [e for e in manifest.get("datasets", [])
                       if e.get("logical_dataset_name") == "new_link_candidates"]
            valid = (len(entries) == 1 and entries[0].get("sha256") == digest
                     and entries[0].get("row_count") == rows)
        if not valid:
            raise PipelineError(f"Inconsistent candidate publication: {marker}")
        identities[name] = {"path": str(marker.resolve()), "sha256": sha256_file(marker)}
    return identities


def _candidates(path: Path, config: Config) -> list[tuple[int, int, str]]:
    validate_parquet(path, CANDIDATES, config.parser.batch_rows)
    rows = []
    keys = set()
    ris = config.sources.ripe_ris
    windows = _candidate_time_windows(path, config)
    for row in iter_rows(path, config.parser.batch_rows):
        low, high = row["asn_low"], row["asn_high"]
        validate_candidate_pair(low, high)
        if (row["detection_date"] != config.run.detection_date
                or row["pipeline_run_id"] != config.run.run_id
                or row["baseline_snapshot"] != config.sources.caida.snapshot_date
                or not row["first_seen"] <= row["last_seen"] < ris.updates_end
                or not all(any(lower <= stamp < upper for lower, upper in windows)
                           for stamp in (row["first_seen"], row["last_seen"]))):
            raise PipelineError("Candidate run/date/baseline/detection-window identity mismatch")
        if (low, high) in keys:
            raise PipelineError("Duplicate candidate pair across input parts")
        keys.add((low, high))
        rows.append((low, high, candidate_identifier(
            config.run.run_id, str(config.run.detection_date), low, high,
        )))
    return sorted(rows)


def _code_identity() -> dict:
    root = Path(__file__).resolve().parents[3]
    revision, dirty = None, None
    try:
        revision_result = subprocess.run(
            ["git", "-C", str(root), "rev-parse", "HEAD"], capture_output=True, text=True, check=False,
        )
        if revision_result.returncode == 0:
            revision = revision_result.stdout.strip()
            status = subprocess.run(
                ["git", "-C", str(root), "status", "--porcelain"],
                capture_output=True, text=True, check=False,
            )
            dirty = bool(status.stdout.strip()) if status.returncode == 0 else None
    except OSError:
        pass
    return {
        "revision": revision, "working_tree_dirty": dirty,
        "python": platform.python_version(),
        "modules_sha256": {
            name: sha256_file(Path(__file__).with_name(name))
            for name in ("topological.py", "dataset.py")
        },
    }


def _validate_csv(
    path: Path, config: Config, expected: list[tuple[int, int, str]] | None = None,
) -> int:
    count = 0
    previous = None
    with path.open(encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames != list(CSV_COLUMNS):
            raise PipelineError("Feature CSV column names/order mismatch")
        for row in reader:
            try:
                pair = int(row["asn_low"]), int(row["asn_high"])
                validate_candidate_pair(*pair)
                if (len(row) != len(CSV_COLUMNS) or pair[0] >= pair[1]
                        or (previous is not None and pair <= previous)
                        or row["candidate_id"] != candidate_identifier(
                            config.run.run_id, str(config.run.detection_date), *pair,
                        )
                        or not all(math.isfinite(float(row[name])) for name in FEATURE_NAMES)):
                    raise ValueError("Invalid feature row")
                if expected is not None and (
                    count >= len(expected) or (*pair, row["candidate_id"]) != expected[count]
                ):
                    raise ValueError("Candidate mapping mismatch")
            except (TypeError, ValueError, KeyError) as exc:
                raise PipelineError(f"Invalid feature CSV row {count + 1}") from exc
            previous = pair
            count += 1
    if expected is not None and count != len(expected):
        raise PipelineError("Missing candidate rows in feature CSV")
    return count


def validate_feature_dataset(path: Path) -> dict:
    """Verify COMPLETE and the portable CSV handoff without reopening source data."""
    manifest = read_json(path.with_suffix(".manifest.json"))
    if (manifest.get("status") != "COMPLETE"
            or manifest.get("feature_specification") != FEATURE_VERSION
            or manifest.get("feature_names") != list(FEATURE_NAMES)
            or manifest.get("csv_columns") != list(CSV_COLUMNS)
            or manifest.get("feature_column_count") != 18
            or manifest.get("feature_dtype") != "float64"
            or manifest.get("reference", {}).get("representation") != "before_minus_after"):
        raise PipelineError("Incomplete or incompatible feature publication")
    try:
        config = Config.model_validate(manifest["configuration"])
        output = manifest["output"]
        if (output["path"] != path.name or output["sha256"] != sha256_file(path)
                or output["size_bytes"] != path.stat().st_size
                or _validate_csv(path, config) != manifest["candidate_rows"]):
            raise PipelineError("Feature output identity/row-count mismatch")
    except (KeyError, TypeError, ValueError) as exc:
        raise PipelineError("Invalid feature publication manifest") from exc
    return manifest


def _extract_topological_features_staged(
    topology: Path, candidates: Path, output_directory: Path, config: Config,
) -> dict:
    """Publish exactly one finite delta18 vector for every validated candidate."""
    config = Config.model_validate(config.model_dump(mode="json"))
    destination = output_directory / "topological_features.csv"
    temporary = output_directory / "topological_features.csv.tmp"
    marker = destination.with_suffix(".manifest.json")
    inputs = (topology, topology.with_suffix(".manifest.json"), candidates)
    for output in (destination, temporary, marker):
        if any(output.resolve() == p.resolve() or output.resolve().is_relative_to(p.resolve())
               for p in inputs):
            raise PipelineError("Feature input/output path collision")
        if output.exists():
            raise PipelineError("Feature destination exists; refusing overwrite")

    topology_identity = _input_identity(topology)
    candidate_identity = _input_identity(candidates)
    graph_marker_hash = sha256_file(inputs[1])
    publication = validate_topology_publication(topology)
    topology_config = Config.model_validate(publication["configuration"])
    if (publication["collector"] != config.sources.ripe_ris.collector
            or publication["window_end_exclusive"] != config.sources.ripe_ris.updates_start.isoformat()
            or publication["configured_days"] != config.sources.ripe_ris.historical_update_days
            or topology_config.run.detection_date != config.run.detection_date
            or topology_config.sources.caida.snapshot_date != config.sources.caida.snapshot_date
            or topology_config.sources.caida.relationships_file != config.sources.caida.relationships_file):
        raise PipelineError("Topology configuration/cutoff is incompatible with feature run")
    graph = TopologyGraph(
        (row["asn_low"], row["asn_high"]) for row in iter_rows(topology, config.parser.batch_rows)
    )
    pairs = _candidates(candidates, config)
    candidate_publications = _candidate_publications(candidates, candidate_identity["sha256"], len(pairs))
    computer = FeatureComputer(graph, ((u, v) for u, v, _ in pairs))
    fallbacks = []
    preexisting_count = 0
    output_directory.mkdir(parents=True, exist_ok=True)
    # This entire directory belongs to the outer publication attempt.
    with temporary.open("x", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle, lineterminator="\n")
        writer.writerow(CSV_COLUMNS)
        for low, high, identifier in pairs:
            computed = computer.compute(low, high)
            writer.writerow((identifier, low, high, *(repr(float(v)) for v in computed.values)))
            if computed.before_fallback:
                fallbacks.append({"candidate_id": identifier, "reason": computed.before_fallback})
            preexisting_count += int(computed.edge_preexisting)
        handle.flush()
        os.fsync(handle.fileno())
    _validate_csv(temporary, config, pairs)
    if (_input_identity(topology) != topology_identity
            or _input_identity(candidates) != candidate_identity
            or sha256_file(inputs[1]) != graph_marker_hash
            or any(sha256_file(Path(entry["path"])) != entry["sha256"]
                   for entry in candidate_publications.values())):
        raise PipelineError("Feature inputs changed during processing; publication aborted")
    temporary.replace(destination)
    result = {
        "status": "COMPLETE", "feature_specification": FEATURE_VERSION,
        "feature_names": list(FEATURE_NAMES), "csv_columns": list(CSV_COLUMNS),
        "feature_column_count": 18, "feature_dtype": "float64", "candidate_rows": len(pairs),
        "configuration": config.model_dump(mode="json"),
        "historical_window_start": publication["window_start"],
        "historical_window_end_exclusive": publication["window_end_exclusive"],
        "detection_window_start": config.sources.ripe_ris.updates_start.isoformat(),
        "detection_window_end_exclusive": config.sources.ripe_ris.updates_end.isoformat(),
        "topology": topology_identity | {"manifest_sha256": graph_marker_hash},
        "candidates": candidate_identity | {"publications": candidate_publications},
        "reference": {
            "paper": "https://www.usenix.org/conference/nsdi24/presentation/holterbach",
            "repository": "https://github.com/bgproutes-io/forged_origin_hijacks_detection",
            "commit": REFERENCE_COMMIT, "representation": "before_minus_after",
        },
        "missing_value_policy": "Reference all-zero BEFORE vector for missing endpoints or "
        "disconnected BEFORE pair; unexpected/AFTER errors abort publication; no NaN/Inf or dropped rows.",
        "before_fallback_counts": dict(Counter(item["reason"] for item in fallbacks)),
        "before_fallback_candidates": fallbacks, "preexisting_candidate_edges": preexisting_count,
        "code": _code_identity(),
        "output": {
            "path": destination.name, "sha256": sha256_file(destination),
            "size_bytes": destination.stat().st_size,
        },
        "labels": None,
    }
    write_json(marker, result)
    validate_feature_dataset(destination)
    return result


def extract_topological_features(
    topology: Path, candidates: Path, output_directory: Path, config: Config,
) -> dict:
    """Publish validated files with COMPLETE last; rollback this attempt on error.

    Filesystem atomicity is per rename, not a two-file transaction. Consumers
    require the COMPLETE manifest. An exclusive attempt directory serializes
    cooperating publishers; unknown preexisting outputs/temps are never removed.
    """
    destination = output_directory / "topological_features.csv"
    marker = destination.with_suffix(".manifest.json")
    legacy_temp = output_directory / "topological_features.csv.tmp"
    inputs = (topology, topology.with_suffix(".manifest.json"), candidates)
    for path in (destination, marker, legacy_temp):
        if any(path.resolve() == p.resolve() or path.resolve().is_relative_to(p.resolve())
               for p in inputs):
            raise PipelineError("Feature input/output path collision")
        if path.exists():
            raise PipelineError("Feature destination exists; refusing overwrite")
    output_directory.mkdir(parents=True, exist_ok=True)
    lock = output_directory / ".topological_features-publishing"
    try:
        lock.mkdir()
    except FileExistsError as exc:
        raise PipelineError("Feature publication attempt already active; refusing overwrite") from exc
    published: list[tuple[Path, tuple[int, int]]] = []
    committed = False
    try:
        # Recheck after exclusive ownership; do not touch another publisher's work.
        if any(p.exists() for p in (destination, marker, legacy_temp)):
            raise PipelineError("Feature destination exists; refusing overwrite")
        with tempfile.TemporaryDirectory(prefix=".topological-features-", dir=output_directory) as directory:
            stage = Path(directory)
            result = _extract_topological_features_staged(topology, candidates, stage, config)
            validate_feature_dataset(stage / destination.name)
            for path in (destination, marker):
                staged = stage / path.name
                stat = staged.stat()
                if path.exists():
                    raise PipelineError("Feature destination appeared; refusing overwrite")
                staged.replace(path)
                published.append((path, (stat.st_dev, stat.st_ino)))
            validate_feature_dataset(destination)
            committed = True
            return result
    finally:
        if not committed:
            # Reverse order revokes completion before removing the unpublished CSV.
            for path, identity in reversed(published):
                try:
                    stat = path.stat()
                    if (stat.st_dev, stat.st_ino) == identity:
                        path.unlink()
                except FileNotFoundError:
                    pass
        lock.rmdir()
