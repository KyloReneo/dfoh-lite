"""Isolated, streaming publication of strictly pre-detection RIS Updates."""

from collections.abc import Iterator
from datetime import datetime, timedelta
from pathlib import Path
from urllib.parse import urlsplit

import pyarrow as pa

from dfoh.config import Config
from dfoh.constants import SCHEMA_VERSION
from dfoh.exceptions import PipelineError
from dfoh.ingestion.downloader import Downloader, existing_valid
from dfoh.ingestion.manifest import read_json, sha256_file, write_json
from dfoh.ingestion.mrt_parser import MRTParser
from dfoh.ingestion.ripe_ris import (
    build_ris_file_url,
    generate_update_filenames,
    validate_update_coverage,
)
from dfoh.preprocessing.edges import build_edges
from dfoh.preprocessing.routes import preprocess_routes
from dfoh.preprocessing.schemas import REJECTED, ROUTES, dataset_size, validate_parquet


def historical_window(config: Config) -> tuple[datetime, datetime]:
    """Revalidate even programmatically mutated settings before any writes."""
    cfg = Config.model_validate(config.model_dump(mode="json"))
    ris = cfg.sources.ripe_ris
    if urlsplit(ris.base_url).path.rstrip("/").split("/")[-1] != ris.collector:
        raise PipelineError("RIS base URL does not identify the configured collector")
    return ris.updates_start - timedelta(days=ris.historical_update_days), ris.updates_start


def historical_directory(config: Config) -> Path:
    start, end = historical_window(config)
    return (
        config.paths.raw / "ripe-ris" / config.sources.ripe_ris.collector
        / "historical" / f"{start:%Y%m%dT%H%M%SZ}-{end:%Y%m%dT%H%M%SZ}"
    )


def historical_output_directory(config: Config) -> Path:
    return config.paths.processed / str(config.run.detection_date) / config.run.run_id / "historical"


def processing_settings(config: Config) -> dict:
    return {
        "parser": config.parser.model_dump(mode="json"),
        "filters": config.filters.model_dump(mode="json"),
        "storage": config.storage.model_dump(mode="json"),
    }


def verified_source(path: Path, url: str) -> dict:
    """Bind cached bytes to their download identity; not upstream availability proof."""
    entries = read_json(path.parent / "manifest.json").get("files", {})
    entry = entries.get(path.name, {})
    if not existing_valid(path, entry, url):
        raise PipelineError(f"Unverified cached source: {path}")
    return {
        "path": str(path.resolve()), "name": path.name, "url": url,
        "sha256": sha256_file(path), "size_bytes": path.stat().st_size,
    }


def output_entry(path: Path, expected: pa.Schema, batch_rows: int) -> dict:
    return {
        "path": path.name, "schema_version": SCHEMA_VERSION,
        "rows": validate_parquet(path, expected, batch_rows),
        "size_bytes": dataset_size(path), "sha256": sha256_file(path),
    }


def validate_output(path: Path, entry: dict, expected: pa.Schema, batch_rows: int) -> None:
    if entry != output_entry(path, expected, batch_rows):
        raise PipelineError(f"Publication output identity mismatch: {path.name}")


def build_historical_updates(config: Config, *, force: bool = False) -> dict:
    """Download failures are fatal; completion is published only after validation."""
    start, end = historical_window(config)
    if start == end:
        raise PipelineError("historical_update_days=0 disables historical Updates")
    if config.parser.backend == "jsonl":
        raise PipelineError("JSONL is fixture-only; historical downloads require auto/python/cli")
    directory = historical_directory(config)
    output = historical_output_directory(config)
    raw = directory.resolve()
    target = output.resolve()
    detection = (
        config.paths.raw / "ripe-ris" / config.sources.ripe_ris.collector
        / str(config.run.detection_date)
    ).resolve()
    if (raw.is_relative_to(target) or target.is_relative_to(raw)
            or raw.is_relative_to(detection) or detection.is_relative_to(raw)
            or target.is_relative_to(detection) or detection.is_relative_to(target)):
        raise PipelineError("Historical and detection/input/output paths overlap")
    # Refuse even an incomplete destination: do not overwrite unknown partial work.
    if output.exists():
        raise PipelineError("Historical destination exists; refusing overwrite")
    names = generate_update_filenames(start, end)
    directory.mkdir(parents=True, exist_ok=True)
    for name in names:
        if (directory / name).resolve().parent != raw:
            raise PipelineError("Historical archive path escapes its cache")
    downloader = Downloader(config.download)
    try:
        for name in names:
            downloader.download(
                build_ris_file_url(config.sources.ripe_ris.base_url, name),
                directory / name, force,
            )
    finally:
        downloader.session.close()
    entries = read_json(directory / "manifest.json").get("files", {})
    coverage = validate_update_coverage(names, directory.glob("updates.*.gz"), entries)
    if coverage["coverage_percentage"] != 100 and not config.sources.ripe_ris.allow_incomplete_coverage:
        raise PipelineError("Historical Update coverage is incomplete")
    unavailable = set(coverage["missing_files"]) | set(coverage["invalid_files"])
    sources = [
        verified_source(
            directory / name, build_ris_file_url(config.sources.ripe_ris.base_url, name),
        )
        for name in names if name not in unavailable
    ]
    parser = MRTParser(config.parser)

    def records() -> Iterator[dict]:
        for source in sources:
            path = Path(source["path"])
            for record in parser.records(path, config.sources.ripe_ris.collector, "update"):
                if (record.record_type != "update"
                        or record.collector != config.sources.ripe_ris.collector
                        or record.source_file != path.name):
                    raise PipelineError("Historical parser source/collector/type mismatch")
                if record.event_time.utcoffset() != timedelta(0):
                    raise PipelineError("Historical events must be timezone-aware UTC")
                yield record.model_dump() | {"source_sha256": source["sha256"]}

    # Exclusive directory ownership also protects against a concurrent publisher.
    output.mkdir(parents=True, exist_ok=False)
    routes = output / "historical_routes.parquet"
    rejected = output / "historical_rejected_paths.parquet"
    edges = output / "historical_observed_edges.parquet"
    metrics = preprocess_routes(
        records(), routes, rejected, config, update_time_bounds=(start, end),
    )
    build_edges(routes, edges, config.parser.batch_rows)
    from dfoh.preprocessing.schemas import EDGES

    # Recheck source identity after streaming, before declaring publication complete.
    for source in sources:
        if verified_source(Path(source["path"]), source["url"]) != source:
            raise PipelineError("Historical source changed during processing")
    result = {
        "status": "COMPLETE", "schema_version": SCHEMA_VERSION,
        "collector": config.sources.ripe_ris.collector,
        "window_start": start.isoformat(), "window_end_exclusive": end.isoformat(),
        "configured_days": config.sources.ripe_ris.historical_update_days,
        "processing": processing_settings(config),
        "allow_incomplete_coverage": config.sources.ripe_ris.allow_incomplete_coverage,
        "coverage": coverage, "sources": sources, "metrics": metrics,
        "outputs": {
            "routes": output_entry(routes, ROUTES, config.parser.batch_rows),
            "rejected": output_entry(rejected, REJECTED, config.parser.batch_rows),
            "edges": output_entry(edges, EDGES, config.parser.batch_rows),
        },
    }
    write_json(output / "historical_updates_manifest.json", result)
    return result
