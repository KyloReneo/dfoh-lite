"""Verified CAIDA/RIB/historical adjacency handoff, independent of candidates."""

import tempfile
from datetime import datetime, timedelta
from itertools import zip_longest
from pathlib import Path

import duckdb
import pyarrow as pa

from dfoh.config import Config
from dfoh.constants import MAX_ASN, RESERVED_ASNS, SCHEMA_VERSION
from dfoh.exceptions import PipelineError
from dfoh.ingestion.caida import parse_caida
from dfoh.ingestion.historical_updates import (
    historical_directory,
    historical_output_directory,
    historical_window,
    output_entry,
    processing_settings,
    validate_output,
    verified_source,
)
from dfoh.ingestion.manifest import read_json, sha256_file, write_json
from dfoh.ingestion.ripe_ris import build_ris_file_url, generate_update_filenames
from dfoh.paths import manifest_reference
from dfoh.preprocessing.aspath import normalize_as_path
from dfoh.preprocessing.candidates import (
    parquet_input,
    require_disk,
    sql_literal,
    validate_rib_topology,
)
from dfoh.preprocessing.edges import extract_path_edges
from dfoh.preprocessing.routes import observation_identifier, path_sequence_identifier
from dfoh.preprocessing.schemas import (
    BASELINE,
    EDGES,
    REJECTED,
    ROUTES,
    atomic_writer,
    iter_rows,
    schema,
    validate_parquet,
)

TOPOLOGY_EDGES = schema("asn_low:u32 asn_high:u32")


def _validate_topology_pair(low: int, high: int) -> None:
    """Reject special/non-uint32 identities; Private ASNs are valid topology nodes."""
    if any(asn < 0 or asn > MAX_ASN or asn in RESERVED_ASNS for asn in (low, high)):
        raise PipelineError(f"Reserved or invalid topology ASN in pair ({low}, {high})")
    if low >= high:
        raise PipelineError("Topology edges must satisfy asn_low < asn_high")


def _verify_caida_derivation(path: Path, raw: Path, config: Config) -> None:
    """Verify every baseline field against the unchanged parser, not source labels."""
    with tempfile.TemporaryDirectory(prefix="dfoh-caida-verify-") as directory:
        temporary = Path(directory)
        derived = temporary / "baseline.parquet"
        parse_caida(
            raw, config.sources.caida.snapshot_date,
            temporary / "relationships.parquet", derived, config.parser.batch_rows,
        )
        with duckdb.connect() as connection:
            connection.execute("SET memory_limit='512MB'")
            connection.execute("SET threads=1")
            connection.execute(f"SET temp_directory={sql_literal(temporary)}")
            connection.execute("SET max_temp_directory_size='4GB'")
            difference = connection.execute(
                f"""WITH supplied AS (SELECT * FROM read_parquet({parquet_input(path)})),
                         derived AS (SELECT * FROM read_parquet({parquet_input(derived)}))
                    SELECT count(*) FROM (
                        (SELECT * FROM supplied EXCEPT ALL SELECT * FROM derived)
                        UNION ALL
                        (SELECT * FROM derived EXCEPT ALL SELECT * FROM supplied)
                    )"""
            ).fetchone()
        if difference is None or difference[0]:
            raise PipelineError(
                "CAIDA baseline differs from its verified raw-source derivation; "
                "re-run 'dfoh parse caida' before building topology"
            )


def _caida_identity(path: Path, config: Config) -> dict:
    cfg = config.sources.caida
    raw = config.paths.raw / "caida" / str(cfg.snapshot_date) / cfg.relationships_file
    source = verified_source(raw, cfg.base_url.rstrip("/") + "/" + cfg.relationships_file)
    rows = validate_parquet(path, BASELINE, config.parser.batch_rows)
    for row in iter_rows(path, config.parser.batch_rows):
        _validate_topology_pair(row["asn_low"], row["asn_high"])
        if (row["snapshot_date"] != cfg.snapshot_date
                or row["source_file"] != cfg.relationships_file
                or row["source_sha256"] != source["sha256"]
                or row["source"] != "CAIDA serial-1 inferred topology"):
            raise PipelineError("CAIDA snapshot/source identity mismatch")
    manifest_path = path.parent / "dataset_manifest.json"
    if manifest_path.exists():
        manifest = read_json(manifest_path)
        datasets = manifest.get("datasets", [])
        if isinstance(datasets, dict):
            # Dedicated baseline publications version the entry, not the root.
            entry = datasets.get("baseline_edges")
            entries = [entry] if isinstance(entry, dict) else []
            valid_format = (manifest.get("status") == "COMPLETE"
                            and manifest.get("schema_version", SCHEMA_VERSION) == SCHEMA_VERSION)
        elif isinstance(datasets, list):
            entries = [e for e in datasets if isinstance(e, dict)
                       and e.get("logical_dataset_name") == "baseline_edges"]
            valid_format = manifest.get("schema_version") == SCHEMA_VERSION
        else:
            entries = []
            valid_format = False
        if not valid_format or len(entries) != 1:
            raise PipelineError("Invalid CAIDA publication manifest")
        entry = entries[0]
        if (manifest_reference(entry.get("relative_path", ""), manifest_path) != path.resolve()
                or entry.get("sha256") != sha256_file(path)
                or entry.get("row_count") != rows
                or entry.get("byte_size") != path.stat().st_size
                or entry.get("schema_version") != SCHEMA_VERSION):
            raise PipelineError("CAIDA publication identity mismatch")
    else:
        _verify_caida_derivation(path, raw, config)
    return {
        "edges": output_entry(path, BASELINE, config.parser.batch_rows),
        "path": str(path.resolve()), "snapshot_date": str(cfg.snapshot_date), "source": source,
    }


def _rib_identity(path: Path, config: Config) -> dict:
    ris = config.sources.ripe_ris
    marker = path.parent / "dataset_manifest.json"
    manifest = validate_rib_topology(path, marker)
    source_path = manifest.get("source_path")
    if not source_path:
        raise PipelineError("Compact RIB is missing source provenance")
    raw = manifest_reference(source_path, marker)
    expected = (
        config.paths.raw / "ripe-ris" / ris.collector
        / str(config.run.detection_date) / ris.rib_file
    ).resolve()
    if raw != expected or raw.name != ris.rib_file:
        raise PipelineError("Compact RIB collector/snapshot/source identity mismatch")
    stamp = datetime.strptime(raw.name, "bview.%Y%m%d.%H%M.gz").replace(tzinfo=ris.updates_start.tzinfo)
    if not ris.updates_start - timedelta(hours=8) <= stamp <= ris.updates_start:
        raise PipelineError("RIB snapshot is incompatible with detection start")
    source = verified_source(raw, build_ris_file_url(ris.base_url, raw.name))
    if source["sha256"] != manifest["source_sha256"]:
        raise PipelineError("Compact RIB raw-source checksum mismatch")
    for row in iter_rows(path, config.parser.batch_rows):
        _validate_topology_pair(row["asn_low"], row["asn_high"])
        if (not row["observation_count"] or not row["unique_peer_count"]
                or row["origin_adjacent_count"] > row["observation_count"]
                or not (row["seen_low_to_high"] or row["seen_high_to_low"])):
            raise PipelineError("Invalid compact RIB edge counts")
    with duckdb.connect() as connection:
        bad = connection.execute(
            f"SELECT count(*) FROM (SELECT asn_low, asn_high FROM read_parquet({parquet_input(path)}) "
            "GROUP BY ALL HAVING count(*) > 1)"
        ).fetchone()
        if bad and bad[0]:
            raise PipelineError("Duplicate compact RIB edge")
    return {
        "path": str(path.resolve()), "snapshot_time": stamp.isoformat(),
        "source": source, "publication": manifest,
    }


def _historical_identity(path: Path, config: Config) -> dict:
    start, end = historical_window(config)
    output = historical_output_directory(config)
    if path.resolve() != (output / "historical_observed_edges.parquet").resolve():
        raise PipelineError("Historical edges must belong to the isolated configured publication")
    marker = output / "historical_updates_manifest.json"
    manifest = read_json(marker)
    if (manifest.get("status") != "COMPLETE"
            or manifest.get("schema_version") != SCHEMA_VERSION
            or manifest.get("collector") != config.sources.ripe_ris.collector
            or manifest.get("window_start") != start.isoformat()
            or manifest.get("window_end_exclusive") != end.isoformat()
            or manifest.get("configured_days") != config.sources.ripe_ris.historical_update_days
            or manifest.get("processing") != processing_settings(config)
            or manifest.get("allow_incomplete_coverage")
            != config.sources.ripe_ris.allow_incomplete_coverage):
        raise PipelineError("Incomplete or incompatible historical publication")
    names = generate_update_filenames(start, end)
    coverage = manifest.get("coverage", {})
    sources = manifest.get("sources", [])
    source_names = [source.get("name") for source in sources]
    missing, invalid = coverage.get("missing_files", []), coverage.get("invalid_files", [])
    unavailable = set(missing) | set(invalid)
    available = [name for name in names if name not in unavailable]
    if (coverage.get("expected_files") != names
            or not unavailable.issubset(names) or set(missing) & set(invalid)
            or coverage.get("present_files") != sorted(set(names) - set(missing))
            or coverage.get("duplicate_logical_intervals") != []
            or coverage.get("coverage_percentage") != 100 * len(available) / len(names)
            or source_names != available
            or (unavailable and not config.sources.ripe_ris.allow_incomplete_coverage)):
        raise PipelineError("Historical coverage/source inventory mismatch")
    directory = historical_directory(config).resolve()
    identities = {}
    for source in sources:
        name = source["name"]
        raw = directory / name
        if raw.resolve().parent != directory:
            raise PipelineError("Historical source escapes isolated cache")
        identity = verified_source(raw, build_ris_file_url(config.sources.ripe_ris.base_url, name))
        if identity != source:
            raise PipelineError("Historical source provenance mismatch")
        identities[name] = identity
    paths = {
        "routes": output / "historical_routes.parquet",
        "rejected": output / "historical_rejected_paths.parquet",
        "edges": path,
    }
    for key, expected in (("routes", ROUTES), ("rejected", REJECTED), ("edges", EDGES)):
        validate_output(paths[key], manifest.get("outputs", {}).get(key, {}), expected, config.parser.batch_rows)

    def validate_event(row: dict) -> None:
        if (not start <= row["event_time"] < end
                or row["collector"] != config.sources.ripe_ris.collector
                or row["source_file"] not in identities):
            raise PipelineError("Historical event outside pre-detection window or source inventory")

    def expected_edges():
        for route in iter_rows(paths["routes"], config.parser.batch_rows):
            validate_event(route)
            if route["source_sha256"] != identities[route["source_file"]]["sha256"]:
                raise PipelineError("Historical route source checksum mismatch")
            if route["event_date"] != route["event_time"].date():
                raise PipelineError("Historical route date mismatch")
            if route["message_type"] == "announcement":
                path_value = tuple(route["as_path"] or [])
                normalized = normalize_as_path(" ".join(map(str, path_value)), config.filters)
                if (not normalized.accepted or normalized.normalized_path != path_value
                        or route["origin_asn"] != normalized.origin_asn
                        or route["observation_id"] != observation_identifier(
                            route["collector"], route["peer_asn"], route["prefix"],
                            route["event_time"], path_value,
                        )
                        or route["path_id"] != route["observation_id"]
                        or route["path_sequence_id"] != path_sequence_identifier(path_value)):
                    raise PipelineError("Historical route acceptance/observation identity mismatch")
            elif route["message_type"] != "withdrawal" or route["as_path"] is not None:
                raise PipelineError("Invalid historical route message")
            yield from extract_path_edges(route)

    # Streaming exact occurrence comparison proves completeness as well as linkage.
    # build_edges emits routes in this same deterministic order.
    for expected_edge, edge in zip_longest(
        expected_edges(), iter_rows(path, config.parser.batch_rows),
    ):
        if edge is not None:
            _validate_topology_pair(edge["asn_low"], edge["asn_high"])
            validate_event(edge)
        if expected_edge != edge:
            raise PipelineError("Historical edge has no exact accepted-route occurrence")
    for rejected in iter_rows(paths["rejected"], config.parser.batch_rows):
        validate_event(rejected)
    return manifest


def validate_topology_publication(path: Path) -> dict:
    """Consumers require completion, exact output identity and canonical ordering."""
    manifest = read_json(path.with_suffix(".manifest.json"))
    if (manifest.get("status") != "COMPLETE"
            or manifest.get("schema_version") != SCHEMA_VERSION):
        raise PipelineError("Incomplete topology publication")
    try:
        config = Config.model_validate(manifest["configuration"])
        start, end = historical_window(config)
        if (manifest["collector"] != config.sources.ripe_ris.collector
                or manifest["window_start"] != start.isoformat()
                or manifest["window_end_exclusive"] != end.isoformat()
                or manifest["configured_days"] != config.sources.ripe_ris.historical_update_days
                or manifest["processing"] != processing_settings(config)
                or set(manifest["sources"]) != {"caida", "rib", "historical_updates"}
                or not manifest["sources"]["caida"]
                or bool(manifest["sources"]["historical_updates"]) != bool(
                    config.sources.ripe_ris.historical_update_days
                )):
            raise PipelineError("Inconsistent topology manifest")
        caida = manifest["sources"]["caida"]
        if (caida["snapshot_date"] != str(config.sources.caida.snapshot_date)
                or caida["source"]["name"] != config.sources.caida.relationships_file
                or caida["edges"]["schema_version"] != SCHEMA_VERSION):
            raise PipelineError("Inconsistent topology CAIDA provenance")
        history = manifest["sources"]["historical_updates"]
        if history is not None:
            if (history["status"] != "COMPLETE"
                    or history["schema_version"] != SCHEMA_VERSION
                    or history["collector"] != manifest["collector"]
                    or history["window_start"] != manifest["window_start"]
                    or history["window_end_exclusive"] != manifest["window_end_exclusive"]
                    or history["configured_days"] != manifest["configured_days"]
                    or history["processing"] != manifest["processing"]):
                raise PipelineError("Inconsistent topology historical provenance")
        if (manifest["coverage"] != (history["coverage"] if history else None)
                or manifest["allow_incomplete_coverage"]
                != config.sources.ripe_ris.allow_incomplete_coverage):
            raise PipelineError("Inconsistent topology coverage")
        rib = manifest["sources"]["rib"]
        if rib is not None:
            stamp = datetime.fromisoformat(rib["snapshot_time"])
            if (stamp.utcoffset() != timedelta(0)
                    or not end - timedelta(hours=8) <= stamp <= end
                    or rib["source"]["name"] != config.sources.ripe_ris.rib_file
                    or rib["publication"]["status"] != "COMPLETE"
                    or rib["publication"]["source_sha256"] != rib["source"]["sha256"]):
                raise PipelineError("Inconsistent topology RIB provenance")
        validate_output(path, manifest["output"], TOPOLOGY_EDGES, config.parser.batch_rows)
    except (KeyError, TypeError, ValueError) as exc:
        raise PipelineError("Invalid topology manifest") from exc
    previous = None
    for row in iter_rows(path):
        pair = row["asn_low"], row["asn_high"]
        _validate_topology_pair(*pair)
        if previous is not None and pair <= previous:
            raise PipelineError("Topology pairs must be unique and lexicographically sorted")
        previous = pair
    return manifest


def build_topology(
    caida_edges: Path,
    historical_update_edges: Path | None,
    destination: Path,
    config: Config,
    *,
    rib_edges: Path | None = None,
) -> dict:
    """Build only adjacency; never discover candidates or write detection evidence."""
    start, end = historical_window(config)
    if bool(config.sources.ripe_ris.historical_update_days) != (historical_update_edges is not None):
        raise PipelineError("Historical input must match historical_update_days (0 disables it)")
    inputs = [p.resolve() for p in (caida_edges, historical_update_edges, rib_edges) if p is not None]
    marker = destination.with_suffix(".manifest.json")
    temporary = destination.with_name(destination.name + ".tmp")
    for output in (destination, marker, temporary):
        if any(output.resolve() == p or output.resolve().is_relative_to(p) for p in inputs):
            raise PipelineError("Topology input/output path collision")
        if output.exists():
            raise PipelineError("Topology destination exists; refusing overwrite")
    sources = {
        "caida": _caida_identity(caida_edges, config),
        "rib": _rib_identity(rib_edges, config) if rib_edges is not None else None,
        "historical_updates": (
            _historical_identity(historical_update_edges, config)
            if historical_update_edges is not None else None
        ),
    }
    # Record before scanning and verify again before publishing completion.
    hashes = {str(p): sha256_file(p) for p in inputs}
    destination.parent.mkdir(parents=True, exist_ok=True)
    require_disk(destination.parent)
    with tempfile.TemporaryDirectory(prefix=".topology-spill-", dir=destination.parent) as spill:
        with duckdb.connect() as connection:
            connection.execute("SET memory_limit='512MB'")
            connection.execute("SET threads=1")
            connection.execute(f"SET temp_directory={sql_literal(spill)}")
            connection.execute("SET max_temp_directory_size='4GB'")
            parts = [
                f"SELECT asn_low, asn_high FROM read_parquet({parquet_input(Path(p))})"
                for p in inputs
            ]
            reader = connection.sql(
                " UNION ".join(parts) + " ORDER BY asn_low, asn_high",
            ).to_arrow_reader(config.parser.batch_rows)
            assert reader is not None
            # Reserve destination exclusively. A failed attempt remains unpublished.
            with destination.open("xb"):
                pass
            with atomic_writer(destination, TOPOLOGY_EDGES, config.parser.batch_rows) as writer:
                for batch in reader:
                    require_disk(destination.parent, batch.nbytes * 2)
                    writer.write_table(pa.Table.from_batches([batch]).cast(TOPOLOGY_EDGES))
    if any(sha256_file(Path(p)) != digest for p, digest in hashes.items()):
        raise PipelineError("Topology input changed during processing")
    result = {
        "status": "COMPLETE", "schema_version": SCHEMA_VERSION,
        "configuration": config.model_dump(mode="json"),
        "collector": config.sources.ripe_ris.collector,
        "window_start": start.isoformat(), "window_end_exclusive": end.isoformat(),
        "configured_days": config.sources.ripe_ris.historical_update_days,
        "processing": processing_settings(config),
        "sources": sources,
        "coverage": sources["historical_updates"]["coverage"] if sources["historical_updates"] else None,
        "allow_incomplete_coverage": config.sources.ripe_ris.allow_incomplete_coverage,
        "output": output_entry(destination, TOPOLOGY_EDGES, config.parser.batch_rows),
        "note": "Historical Updates satisfy L <= event_time < T; RIB snapshot may equal T. "
        "Checksums establish local consistency, not upstream historical availability.",
    }
    write_json(marker, result)
    validate_topology_publication(destination)
    return result
