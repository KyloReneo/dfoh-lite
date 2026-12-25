"""Typer commands for reproducible historical batch stages."""

import json
import logging
import os
import time
from datetime import date, timedelta
from pathlib import Path
from typing import Annotated

import typer

from dfoh.catalog import build_catalog, load_specs, query_catalog, validate_catalog
from dfoh.config import Config, configuration_matches, load_config
from dfoh.features.dataset import extract_topological_features
from dfoh.graph.builder import build_topology
from dfoh.ingestion.historical_updates import build_historical_updates
from dfoh.ingestion.inspection import inspect_mrt
from dfoh.ingestion.manifest import read_json, utc_now
from dfoh.ingestion.pipeline import Pipeline
from dfoh.ingestion.rib_compact import RESERVE, rib_compact
from dfoh.monitoring import RunMonitor, configure_logging, heartbeat, observe
from dfoh.paths import workspace_root
from dfoh.preprocessing.candidate_two_pass import run_two_pass
from dfoh.preprocessing.candidates import detect_candidates
from dfoh.preprocessing.dfoh_export import export_new_edges
from dfoh.preprocessing.quality import validate_outputs

app = typer.Typer(
    no_args_is_help=True,
    help="Historical BGP new-link candidate pipeline (not a hijack classifier).",
)
ConfigOption = Annotated[Path, typer.Option("--config", help="YAML configuration path")]
catalog_app = typer.Typer(no_args_is_help=True)
app.add_typer(catalog_app, name="catalog")


@catalog_app.command("build")
def catalog_build(
    output: Annotated[Path, typer.Option("--output")] = Path("data/dfoh_prototype.duckdb"),
    root: Annotated[Path | None, typer.Option("--root")] = None,
    spec: Annotated[Path | None, typer.Option("--spec", help="Portable JSON dataset recipe")] = None,
) -> None:
    """Build only a catalog; validate/read but never alter canonical datasets."""
    base = workspace_root(root)
    output = output if output.is_absolute() else base / output
    spec = spec if spec is None or spec.is_absolute() else base / spec
    typer.echo(json.dumps(build_catalog(output, base, load_specs(spec) if spec else None), indent=2, default=str))


@catalog_app.command("validate")
def catalog_validate(catalog: Annotated[Path, typer.Option("--catalog")]) -> None:
    """Validate a views-only catalog read-only from any working directory."""
    typer.echo(json.dumps(validate_catalog(catalog), indent=2, default=str))


@catalog_app.command("query")
def catalog_query(catalog: Annotated[Path, typer.Option("--catalog")],
                  sql: Annotated[str, typer.Option("--sql")]) -> None:
    """Execute one read-only SELECT, displaying at most 1000 rows."""
    typer.echo(json.dumps(query_catalog(catalog, sql), indent=2, default=str))
DateOption = Annotated[str | None, typer.Option("--detection-date")]
CollectorOption = Annotated[str | None, typer.Option("--collector")]
BackendOption = Annotated[str | None, typer.Option("--parser-backend")]


@app.callback()
def select_workspace(
    root: Annotated[Path | None, typer.Option("--root", help="Workspace root for relative paths (or DFOH_ROOT)")] = None,
) -> None:
    """Select workspace explicitly; existing cwd semantics remain the default."""
    if root is not None or os.environ.get("DFOH_ROOT"):
        directory = workspace_root(root)
        if not directory.is_dir():
            raise typer.BadParameter(f"Workspace directory does not exist: {directory}")
        os.chdir(directory)


def configured(
    path: Path,
    detection_date: str | None,
    collector: str | None,
    backend: str | None,
    log_level: str,
) -> Config:
    """Apply coherent date/collector CLI overrides before final validation."""
    level = log_level.upper()
    if level not in {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}:
        raise ValueError("Unknown --log-level")
    logging.basicConfig(level=level, format="%(asctime)sZ %(levelname)s %(message)s", force=True)
    logging.Formatter.converter = time.gmtime
    data = load_config(path).model_dump(mode="json")
    ris = data["sources"]["ripe_ris"]
    if detection_date:
        day = date.fromisoformat(detection_date)
        old_day = date.fromisoformat(data["run"]["detection_date"])
        data["run"]["detection_date"] = detection_date
        data["run"]["run_id"] = data["run"]["run_id"].replace(str(old_day), detection_date)
        ris.update(
            updates_start=f"{day}T00:00:00Z",
            updates_end=f"{day + timedelta(days=1)}T00:00:00Z",
            month=day.strftime("%Y.%m"),
            rib_file=day.strftime("bview.%Y%m%d.0000.gz"),
        )
        snapshot = day.replace(day=1)
        data["sources"]["caida"].update(
            snapshot_date=str(snapshot),
            relationships_file=snapshot.strftime("%Y%m%d.as-rel.txt.bz2"),
        )
    if collector:
        old = ris["collector"]
        ris["base_url"] = ris["base_url"].replace(f"/{old}/", f"/{collector}/")
        ris["collector"] = collector
        data["run"]["run_id"] = data["run"]["run_id"].replace(old, collector)
    if backend:
        data["parser"]["backend"] = backend
    return Config.model_validate(data)


def execute(
    command: str,
    config: Path,
    detection_date: str | None,
    collector: str | None,
    force: bool,
    backend: str | None,
    log_level: str,
) -> None:
    """Execute one command with consistent errors and nonzero exit status."""
    try:
        cfg = configured(config, detection_date, collector, backend, log_level)
        if command == "config validate":
            typer.echo(f"Configuration valid: {config.name}")
            return
        # Logging/monitoring storage must never be a processing prerequisite.
        try:
            configure_logging(
                cfg.paths.processed / str(cfg.run.detection_date), log_level.upper(),
                cfg.run.run_id, command,
            )
        except Exception:
            pass
        pipeline = Pipeline(cfg, force)
        actions = {
            "source list": lambda: typer.echo(
                json.dumps(pipeline.inventory(), indent=2, default=str)
            ),
            "download caida": lambda: pipeline.download("caida"),
            "download ris": lambda: pipeline.download("ris"),
            "download update": lambda: pipeline.download("update"),
            "download rib": lambda: pipeline.download("rib"),
            "parse caida": pipeline.parse_caida,
            "parse ris": pipeline.parse_ris,
            "parse updates": pipeline.parse_updates,
            "preprocess routes": pipeline.routes,
            "build edges": pipeline.edges,
            "detect candidates": pipeline.candidates,
            "validate outputs": lambda: validate_outputs(
                pipeline.outputs, pipeline.manifest_path, cfg
            ),
            "run": pipeline.run,
            "report": lambda: pipeline.finish(utc_now()),
        }
        with RunMonitor(pipeline.processed / cfg.run.run_id, cfg.run.run_id):
            observe("stage_transition", stage=command)
            with heartbeat(command, list(pipeline.outputs.values())):
                actions[command]()
    except Exception as exc:
        logging.exception("%s: %s", type(exc).__name__, exc)
        raise typer.Exit(1) from exc


def _register(group: typer.Typer, name: str, command: str) -> None:
    def invoke(
        config: ConfigOption = Path("configs/default.yaml"),
        detection_date: DateOption = None,
        collector: CollectorOption = None,
        force_download: Annotated[bool, typer.Option("--force-download")] = False,
        parser_backend: BackendOption = None,
        log_level: Annotated[str, typer.Option("--log-level")] = "INFO",
    ) -> None:
        execute(
            command, config, detection_date, collector, force_download, parser_backend, log_level
        )

    invoke.__doc__ = f"Execute {command}."
    group.command(name)(invoke)


for group_name, commands in {
    "config": ["validate"],
    "source": ["list"],
    "download": ["caida", "ris", "update", "rib"],
    "parse": ["caida", "ris", "updates"],
    "preprocess": ["routes"],
    "build": ["edges"],
    "detect": ["candidates"],
    "validate": ["outputs"],
}.items():
    group_app = typer.Typer(no_args_is_help=True)
    for command_name in commands:
        _register(group_app, command_name, f"{group_name} {command_name}")
    app.add_typer(group_app, name=group_name)
_register(app, "run", "run")
_register(app, "report", "report")


def parse_rib_compact(
    source: Annotated[Path, typer.Argument(help="Cached RIB/bview source; never downloads")],
    config: ConfigOption = Path("configs/default.yaml"),
    max_elements: Annotated[int, typer.Option("--max-elements", min=0)] = 1000000,
) -> None:
    """Opt-in compact RIB aggregates; capped at one million elements by default."""
    try:
        cfg = load_config(config)
        directory = cfg.paths.processed / str(cfg.run.detection_date) / cfg.run.run_id
        with RunMonitor(
            directory, cfg.run.run_id, configured_disk_reserve_bytes=RESERVE
        ):
            result = rib_compact(source, cfg, max_elements)
        typer.echo(json.dumps(result, indent=2))
    except Exception as exc:
        typer.echo(f"{type(exc).__name__}: {exc}", err=True)
        raise typer.Exit(1) from exc


parse_group = next(group.typer_instance for group in app.registered_groups if group.name == "parse")
assert parse_group is not None
parse_group.command("rib-compact")(parse_rib_compact)


detect_group = next(group.typer_instance for group in app.registered_groups if group.name == "detect")
assert detect_group is not None


@detect_group.command("candidates-with-rib")
def candidates_with_rib(
    baseline: Annotated[Path, typer.Option("--baseline")],
    rib_edges: Annotated[Path, typer.Option("--rib-edges")],
    rib_manifest: Annotated[Path, typer.Option("--rib-manifest")],
    update_routes: Annotated[Path, typer.Option("--update-routes")],
    update_edges: Annotated[Path, typer.Option("--update-edges")],
    output_directory: Annotated[Path, typer.Option("--output-directory")],
    config: ConfigOption = Path("configs/default.yaml"),
) -> None:
    """Detect update-only candidates absent from CAIDA and a validated compact RIB."""
    try:
        cfg = load_config(config)
        with RunMonitor(output_directory / cfg.run.run_id, cfg.run.run_id):
            result = detect_candidates(
                baseline, update_edges, update_routes,
                output_directory / "new_link_candidates.parquet",
                output_directory / "candidate_paths.parquet", cfg,
                rib_edges=rib_edges, rib_manifest=rib_manifest,
                topology=output_directory / "known_topology.parquet",
            )
        typer.echo(json.dumps(result, indent=2))
    except Exception as exc:
        typer.echo(f"{type(exc).__name__}: {exc}", err=True)
        raise typer.Exit(1) from exc


@detect_group.command("candidates-two-pass")
def candidates_two_pass(
    baseline: Annotated[Path, typer.Option("--baseline")],
    rib_edges: Annotated[Path, typer.Option("--rib-edges")],
    rib_manifest: Annotated[Path, typer.Option("--rib-manifest")],
    update_routes: Annotated[Path, typer.Option("--update-routes")],
    update_edges: Annotated[Path, typer.Option("--update-edges")],
    output_directory: Annotated[Path, typer.Option("--output-directory")],
    config: ConfigOption = Path("configs/default.yaml"),
    dry_run: Annotated[bool, typer.Option("--dry-run")] = False,
) -> None:
    """Candidate-only two-pass export; dry-run reads footers without execution."""
    try:
        cfg = load_config(config)
        if dry_run:
            result = run_two_pass(baseline, rib_edges, rib_manifest, update_edges, update_routes,
                                  output_directory, cfg, dry_run=True)
        else:
            with RunMonitor(output_directory / cfg.run.run_id, cfg.run.run_id):
                result = run_two_pass(baseline, rib_edges, rib_manifest, update_edges, update_routes,
                                      output_directory, cfg)
        typer.echo(json.dumps(result, indent=2))
    except Exception as exc:
        typer.echo(f"{type(exc).__name__}: {exc}", err=True)
        raise typer.Exit(1) from exc


@app.command("export-dfoh")
def export_dfoh(
    candidate_directory: Annotated[Path, typer.Option("--candidate-directory")],
    update_routes: Annotated[Path, typer.Option("--update-routes")],
    update_edges: Annotated[Path, typer.Option("--update-edges")],
    checkpoint: Annotated[Path, typer.Option("--checkpoint")],
    output_directory: Annotated[Path, typer.Option("--output-directory")],
    config: ConfigOption = Path("configs/default.yaml"),
) -> None:
    """Export a completed candidate handoff using the run configuration."""
    try:
        typer.echo(json.dumps(export_new_edges(candidate_directory, update_routes, update_edges,
                                               checkpoint, output_directory,
                                               filters=load_config(config).filters), indent=2))
    except Exception as exc:
        typer.echo(f"{type(exc).__name__}: {exc}", err=True)
        raise typer.Exit(1) from exc


@app.command("status")
def run_status(
    run_id: Annotated[str, typer.Option("--run-id")],
    config: ConfigOption = Path("configs/default.yaml"),
) -> None:
    """Read the last durable snapshot without starting or resuming a pipeline."""
    root = load_config(config).paths.processed
    matches = [path for path in root.glob("*/*/run_status.json") if path.parent.name == run_id]
    if not matches:
        typer.echo(f"No persisted status for run {run_id}", err=True)
        raise typer.Exit(1)
    latest = max(matches, key=lambda path: path.stat().st_mtime)
    typer.echo(latest.read_text(encoding="utf-8"))


@app.command("resume")
def resume_run(
    run_id: Annotated[str, typer.Option("--run-id")],
    config: ConfigOption = Path("configs/default.yaml"),
) -> None:
    """Resume the saved MRT source set, without downloads or candidate changes."""
    try:
        cfg = load_config(config)
        if cfg.run.run_id != run_id:
            raise ValueError("--run-id must match the supplied configuration")
        pipeline = Pipeline(cfg)
        compact_request = read_json(pipeline.interim / run_id / "rib_compact" / "request.json")
        if compact_request:
            if not configuration_matches(compact_request["config"], cfg.model_dump(mode="json")):
                raise ValueError("Resume configuration changed")
            with RunMonitor(
                pipeline.processed / run_id,
                run_id,
                configured_disk_reserve_bytes=RESERVE,
            ):
                rib_compact(Path(compact_request["source"]), cfg, compact_request["max_elements"])
            return
        request = read_json(pipeline.interim / run_id / "source_batches" / "request.json")
        if not request:
            raise ValueError("No saved source-batch request for this run")
        if not configuration_matches(request["config"], cfg.model_dump(mode="json")):
            raise ValueError("Resume configuration changed")
        sources = [(Path(path), kind) for path, kind in request["sources"]]
        with RunMonitor(pipeline.processed / run_id, run_id):
            pipeline.parse_ris(sources)
    except Exception as exc:
        typer.echo(f"{type(exc).__name__}: {exc}", err=True)
        raise typer.Exit(1) from exc

@app.command("inspect-mrt")
def inspect_local_mrt(
    source: Annotated[Path, typer.Argument(help="Existing local MRT file; never downloads")],
    record_type: Annotated[str, typer.Option("--record-type", help="rib or update")] = "update",
    config: ConfigOption = Path("configs/real-one-update.yaml"),
    max_records: Annotated[int, typer.Option("--max-records", min=0)] = 0,
    parser_backend: BackendOption = None,
    output: Annotated[str, typer.Option("--output", help="json or text")] = "json",
) -> None:
    """Report parser elements, normalization/rejection counts and edge occurrences.

    The counts describe one decoded local file only: no CAIDA baseline is
    loaded and no candidates are produced. Records are BGPKIT per-prefix
    elements, not MRT binary envelopes.
    """
    try:
        cfg = load_config(config)
        if parser_backend:
            data = cfg.model_dump(mode="json")
            data["parser"]["backend"] = parser_backend
            cfg = Config.model_validate(data)
        result = inspect_mrt(source, record_type, cfg, max_records)
        counts = result["counts"]
        if output == "text":
            typer.echo(f"source_file        {result['source_file']}")
            typer.echo(f"source_sha256      {result['source_sha256']}")
            typer.echo(f"parser_backend     {result['parser_backend']}")
            typer.echo(f"record_type        {result['record_type']}")
            typer.echo(f"records            {counts['records']}")
            typer.echo(f"announcements      {counts['announcements']}")
            typer.echo(f"withdrawals        {counts['withdrawals']}")
            typer.echo(f"accepted_paths     {counts['accepted_paths']}")
            typer.echo(f"rejected_paths     {counts['rejected_paths']}")
            for reason, value in sorted(counts["rejection_counts_by_reason"].items()):
                typer.echo(f"rejected[{reason}] {value}")
            typer.echo(f"observed_edges     {counts['observed_edges']}")
            typer.echo(f"limited            {result['limited']} (max_records={result['max_records']})")
        else:
            typer.echo(json.dumps(result, indent=2, default=str))
    except Exception as exc:
        typer.echo(f"{type(exc).__name__}: {exc}", err=True)
        raise typer.Exit(1) from exc


@app.command("build-historical-updates")
def build_historical_updates_command(
    config: ConfigOption = Path("configs/default.yaml"),
    force_download: Annotated[bool, typer.Option("--force-download")] = False,
) -> None:
    """Publish isolated pre-detection Update routes and edge occurrences."""
    try:
        result = build_historical_updates(load_config(config), force=force_download)
        typer.echo(json.dumps(result, indent=2, default=str))
    except Exception as exc:
        typer.echo(f"{type(exc).__name__}: {exc}", err=True)
        raise typer.Exit(1) from exc


@app.command("build-topology")
def build_topology_command(
    config: ConfigOption = Path("configs/default.yaml"),
    rib_edges: Annotated[Path | None, typer.Option("--rib-edges")] = None,
) -> None:
    """Publish CAIDA, optional verified RIB and pre-detection Update adjacency."""
    try:
        cfg = load_config(config)
        day = cfg.paths.processed / str(cfg.run.detection_date)
        run = day / cfg.run.run_id
        history = (
            run / "historical" / "historical_observed_edges.parquet"
            if cfg.sources.ripe_ris.historical_update_days else None
        )
        result = build_topology(
            day / "baseline_edges.parquet", history, run / "topology_edges.parquet",
            cfg, rib_edges=rib_edges,
        )
        typer.echo(json.dumps(result, indent=2, default=str))
    except Exception as exc:
        typer.echo(f"{type(exc).__name__}: {exc}", err=True)
        raise typer.Exit(1) from exc


@app.command("extract-topological-features")
def extract_topological_features_command(
    candidates: Annotated[Path | None, typer.Option("--candidates", help="Existing CANDIDATES Parquet file/dataset")] = None,
    config: ConfigOption = Path("configs/default.yaml"),
    topology: Annotated[Path | None, typer.Option("--topology")] = None,
    output_directory: Annotated[Path | None, typer.Option("--output-directory")] = None,
) -> None:
    """Publish the paper's 18 delta features without changing candidate discovery."""
    try:
        cfg = load_config(config)
        run = cfg.paths.processed / str(cfg.run.detection_date) / cfg.run.run_id
        result = extract_topological_features(
            topology if topology is not None else run / "topology_edges.parquet",
            candidates if candidates is not None else (
                cfg.paths.processed / str(cfg.run.detection_date) / "new_link_candidates.parquet"
            ),
            output_directory if output_directory is not None else run, cfg,
        )
        typer.echo(json.dumps(result, indent=2, default=str))
    except Exception as exc:
        typer.echo(f"{type(exc).__name__}: {exc}", err=True)
        raise typer.Exit(1) from exc


@app.command("expand-updates")
def expand_updates_command(
    parent_config: Annotated[Path, typer.Option("--parent-config")],
    config: ConfigOption = Path("configs/server.yaml"),
) -> None:
    """Publish immutable cumulative updates from verified cache; never download."""
    from dfoh.ingestion.expanded_updates import expand_updates

    try:
        result = expand_updates(load_config(config), load_config(parent_config))
        typer.echo(json.dumps(result, indent=2, default=str))
    except Exception as exc:
        typer.echo(f"{type(exc).__name__}: {exc}", err=True)
        raise typer.Exit(1) from exc


@app.command("export-ml-topological")
def export_ml_topological_command(
    candidates: Annotated[Path, typer.Option("--candidates")],
    evidence: Annotated[Path, typer.Option("--evidence")],
    features: Annotated[Path, typer.Option("--features")],
    topology: Annotated[Path, typer.Option("--topology")],
    output_directory: Annotated[Path, typer.Option("--output-directory")],
    config: ConfigOption = Path("configs/server.yaml"),
) -> None:
    """Publish metadata plus existing 18 features; no labels or feature calculation."""
    from dfoh.exports.ml_topological import export_ml_topological

    try:
        result = export_ml_topological(candidates, evidence, features, topology,
                                       output_directory, load_config(config))
        typer.echo(json.dumps(result, indent=2, default=str))
    except Exception as exc:
        typer.echo(f"{type(exc).__name__}: {exc}", err=True)
        raise typer.Exit(1) from exc


@app.command("export-ml-full")
def export_ml_full_command(
    ml_csv: Annotated[Path, typer.Option("--ml-csv")],
    evidence: Annotated[Path, typer.Option("--evidence")],
    topology: Annotated[Path, typer.Option("--topology")],
    peeringdb: Annotated[Path, typer.Option("--peeringdb")],
    as_org: Annotated[Path, typer.Option("--as-org")],
    radb: Annotated[Path, typer.Option("--radb")],
    cones: Annotated[Path, typer.Option("--cones")],
    trusted_models: Annotated[Path, typer.Option(
        "--trusted-models", help="Only use trusted local models. Loading joblib can execute code."
    )],
    output_directory: Annotated[Path, typer.Option("--output-directory")],
    config: ConfigOption = Path("configs/server-2h.yaml"),
) -> None:
    """Export 27 numeric features per distinct candidate and observed AS path."""
    from dfoh.exports.full import export_ml_full

    try:
        result = export_ml_full(ml_csv, evidence, topology, peeringdb, as_org, radb, cones,
                                trusted_models, output_directory, load_config(config))
        typer.echo(json.dumps(result["counts"], indent=2))
    except Exception as exc:
        typer.echo(f"{type(exc).__name__}: {exc}", err=True)
        raise typer.Exit(1) from exc


if __name__ == "__main__":
    app()
