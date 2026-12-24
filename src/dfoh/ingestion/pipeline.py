"""Dependency-ordered pipeline with checksum-aware stage checkpoints."""

import logging
import time
from collections.abc import Callable
from pathlib import Path

from dfoh.config import Config, configuration_matches, metadata_matches
from dfoh.constants import PIPELINE_VERSION, SCHEMA_VERSION
from dfoh.exceptions import DownloadError, PipelineError
from dfoh.ingestion.caida import parse_caida
from dfoh.ingestion.downloader import Downloader, existing_valid
from dfoh.ingestion.manifest import read_json, sha256_file, utc_now, write_json
from dfoh.ingestion.mrt_parser import MRTParser
from dfoh.ingestion.resume import SourceBatches, parse_sources
from dfoh.ingestion.ripe_ris import (
    build_ris_file_url,
    generate_update_filenames,
    validate_update_coverage,
)
from dfoh.monitoring import heartbeat, observe
from dfoh.preprocessing.candidates import detect_candidates
from dfoh.preprocessing.edges import build_edges
from dfoh.preprocessing.quality import dataset_manifest, summarize, validate_outputs
from dfoh.preprocessing.routes import preprocess_routes
from dfoh.preprocessing.schemas import SCHEMAS, dataset_size, validate_parquet

LOG = logging.getLogger(__name__)


class Pipeline:
    """Single historical batch; fixture mode requires explicit local input paths."""

    def __init__(self, config: Config, force: bool = False):
        self.config = config
        self.force = force
        self.day = str(config.run.detection_date)
        self.interim = config.paths.interim / self.day
        self.processed = config.paths.processed / self.day
        self.caida_dir = config.paths.raw / "caida" / str(config.sources.caida.snapshot_date)
        self.ris_dir = config.paths.raw / "ripe-ris" / config.sources.ripe_ris.collector / self.day
        self.outputs = {
            name: (
                self.processed
                if name in {"baseline_edges", "new_link_candidates", "candidate_paths"}
                else self.interim
            )
            / (name if name in {"routes_clean", "rejected_paths", "observed_edges"} else f"{name}.parquet")
            for name in SCHEMAS
            if name != "mrt_records" or config.parser.persist_mrt_records
        }
        self.state_path = self.interim / "stage_state.json"
        self.report_path = self.processed / "quality_report.json"
        self.manifest_path = self.processed / "dataset_manifest.json"
        for directory in (self.interim, self.processed, self.caida_dir, self.ris_dir):
            directory.mkdir(parents=True, exist_ok=True)
        self.state = read_json(self.state_path)
        self.metrics: dict = {}
        self.coverage: dict = {}
        self.parser_backend: str = config.parser.backend
        self.raw_sources: list[Path] = []
        self.benchmarks: dict[str, dict] = read_json(self.interim / "download_benchmarks.json")

    def inventory(self) -> list[dict]:
        """Return all real source URLs and deterministic local names."""
        caida = self.config.sources.caida
        ris = self.config.sources.ripe_ris
        files = [ris.rib_file] + generate_update_filenames(
            ris.updates_start, ris.updates_end, ris.update_interval_minutes
        )
        result = [
            {
                "kind": "caida",
                "url": caida.base_url.rstrip("/") + "/" + caida.relationships_file,
                "path": self.caida_dir / caida.relationships_file,
            }
        ]
        result.extend(
            {
                "kind": "rib" if name == ris.rib_file else "update",
                "url": build_ris_file_url(ris.base_url, name),
                "path": self.ris_dir / name,
            }
            for name in files
        )
        return result

    def download(self, source: str) -> None:
        """Download the requested inventory with integrity manifests."""
        started = time.monotonic()
        observe("stage_transition", stage="download_" + source)
        LOG.info(
            "stage=download_%s inputs=HTTPS_inventory outputs=raw_manifest mode=verify_or_download",
            source,
        )
        downloader = Downloader(self.config.download)
        try:
            for item in self.inventory():
                if item["kind"] not in ({"rib", "update"} if source == "ris" else {source}):
                    continue
                try:
                    downloader.download(item["url"], item["path"], self.force)
                except DownloadError as exc:
                    if (
                        source == "ris"
                        and item["kind"] == "update"
                        and self.config.sources.ripe_ris.allow_incomplete_coverage
                    ):
                        LOG.warning("Explicit incomplete coverage: %s", exc)
                    else:
                        raise
        finally:
            downloader.session.close()
            elapsed = time.monotonic() - started
            self.benchmarks["download_" + source] = {
                "duration_seconds": elapsed,
                "mode": "verify_or_download",
                "rows_per_second": None,
                "output_bytes": sum(
                    item["path"].stat().st_size for item in self.inventory()
                    if item["path"].is_file()
                    and item["kind"] in ({"rib", "update"} if source == "ris" else {source})
                ),
            }
            write_json(self.interim / "download_benchmarks.json", self.benchmarks)
            LOG.info("stage=download_%s elapsed_seconds=%.3f", source, elapsed)

    def validate_raw(self) -> None:
        """Require verified CAIDA/RIB and, by default, complete update coverage."""
        inventory = self.inventory()
        for item in inventory:
            if item["kind"] == "update":
                continue
            path = item["path"]
            entry = read_json(path.parent / "manifest.json").get("files", {}).get(path.name, {})
            if not existing_valid(path, entry, item["url"]):
                raise PipelineError(
                    f"Missing/unverified input {path.name}; run download with --force-download if corrupt"
                )
        expected = [item["path"].name for item in inventory if item["kind"] == "update"]
        entries = read_json(self.ris_dir / "manifest.json").get("files", {})
        self.coverage = validate_update_coverage(
            expected, self.ris_dir.glob("updates.*.gz"), entries
        )
        write_json(self.interim / "update_coverage.json", self.coverage)
        if (
            self.coverage["coverage_percentage"] != 100
            and not self.config.sources.ripe_ris.allow_incomplete_coverage
        ):
            raise PipelineError(
                "Incomplete RIS coverage; inspect update_coverage.json or explicitly allow_incomplete_coverage"
            )

    def stage(
        self, name: str, inputs: list[Path], outputs: list[str], action: Callable[[], dict]
    ) -> dict:
        """Reuse only checksum-valid outputs with identical config and parents."""
        started = time.monotonic()
        observe("stage_transition", stage=name)
        fingerprints = {str(path): sha256_file(path) for path in inputs}
        signature = {
            "schema_version": SCHEMA_VERSION,
            "pipeline_version": PIPELINE_VERSION,
            "config": self.config.model_dump(mode="json"),
            "parents": fingerprints,
        }
        previous = self.state.get(name, {})
        valid = metadata_matches(previous.get("signature"), signature) and previous.get("status") != "pending"
        if name == "parse_caida" and not (self.interim / "caida_quality.json").is_file():
            valid = False
        if valid:
            for output in outputs:
                path = self.outputs[output]
                if path.is_dir() and not (path / "_dataset.json").is_file():
                    valid = False
                    break
                if not path.exists() or previous.get("checksums", {}).get(output) != sha256_file(
                    path
                ):
                    valid = False
                    break
                validate_parquet(path, SCHEMAS[output], self.config.parser.batch_rows)
        LOG.info(
            "stage=%s inputs=%s outputs=%s mode=%s",
            name,
            [p.name for p in inputs],
            outputs,
            "reuse" if valid else "recompute",
        )
        if valid:
            metrics = previous.get("metrics", {})
        else:
            if name == "parse_caida":
                # Preserve last valid files, but revoke their lineage before attempting
                # new inputs. A failed action must never leave a reusable checkpoint.
                for stage_name in ("parse_caida", "candidates"):
                    stale = self.state.pop(stage_name, {})
                    for metric in stale.get("metrics", {}):
                        self.metrics.pop(metric, None)
                    self.benchmarks.pop(stage_name, None)
                self.state[name] = {"signature": signature, "status": "pending"}
                write_json(self.state_path, self.state)
            with heartbeat(name, [self.outputs[key] for key in outputs]):
                metrics = action()
            self.state[name] = {
                "signature": signature,
                "checksums": {key: sha256_file(self.outputs[key]) for key in outputs},
                "metrics": metrics,
            }
            write_json(self.state_path, self.state)
        elapsed = time.monotonic() - started
        rows = sum(
            validate_parquet(self.outputs[key], SCHEMAS[key], self.config.parser.batch_rows)
            for key in outputs
        )
        self.benchmarks[name] = {
            "duration_seconds": elapsed,
            "mode": "reuse" if valid else "recompute",
            "source_bytes": sum(dataset_size(path) for path in set(inputs)),
            "output_bytes": sum(dataset_size(self.outputs[key]) for key in outputs),
            "output_rows": rows,
            "rows_per_second": rows / elapsed if elapsed > 0 and not valid else None,
            "row_basis": "sum of stage output rows; includes multiple outputs",
        }
        self.state[name]["benchmark"] = self.benchmarks[name]
        write_json(self.state_path, self.state)
        self.metrics.update(metrics)
        LOG.info(
            "stage=%s counts=%s elapsed_seconds=%.3f", name, metrics, time.monotonic() - started
        )
        return metrics

    def parse_caida(self, source: Path | None = None) -> None:
        """Parse a verified source, or an explicitly supplied test fixture."""
        if source is None:
            source = self.caida_dir / self.config.sources.caida.relationships_file
            entry = read_json(source.parent / "manifest.json").get("files", {}).get(source.name, {})
            url = self.config.sources.caida.base_url.rstrip("/") + "/" + source.name
            if not existing_valid(source, entry, url):
                raise PipelineError("Unverified CAIDA input; run download caida first")
        self.stage(
            "parse_caida",
            [source],
            ["caida_relationships", "baseline_edges"],
            lambda: parse_caida(
                source,
                self.config.sources.caida.snapshot_date,
                self.outputs["caida_relationships"],
                self.outputs["baseline_edges"],
                self.config.parser.batch_rows,
            ),
        )

    def parse_updates(self) -> None:
        """Parse only the configured updates from the verified persistent store."""
        sources = []
        entries = read_json(self.ris_dir / "manifest.json").get("files", {})
        for item in self.inventory():
            if item["kind"] != "update":
                continue
            path = item["path"]
            if not existing_valid(path, entries.get(path.name, {}), item["url"]):
                raise PipelineError(
                    f"Missing/unverified update {path.name}; run download update first"
                )
            sources.append((path, "update"))
        self.parse_ris(sources)

    def parse_ris(self, sources: list[tuple[Path, str]] | None = None) -> None:
        """Stream parser output to a typed normalized MRT intermediate."""
        parser = MRTParser(self.config.parser)
        self.parser_backend = parser.backend
        if sources is None:
            self.validate_raw()
            invalid = set(self.coverage["invalid_files"] + self.coverage["missing_files"])
            sources = [
                (item["path"], item["kind"])
                for item in self.inventory()
                if item["kind"] != "caida" and item["path"].name not in invalid
            ]
        self.raw_sources.extend(path for path, _ in sources)
        root = self.interim / self.config.run.run_id / "source_batches"
        # Even a stage-cache hit must not bypass batch fingerprint/corruption checks.
        for path, kind in sources:
            SourceBatches(root, path, kind, self.config, parser.backend)

        def action() -> dict:
            return parse_sources(sources, self.config, parser, root, self.outputs)

        if not self.config.parser.persist_mrt_records:
            name = "parse_routes_" + parser.backend
            self.stage(name, [path for path, _ in sources], ["routes_clean", "rejected_paths"], action)
            self.state[name]["sources"] = [[str(path), kind] for path, kind in sources]
            write_json(self.state_path, self.state)
            return

        self.stage(
            "parse_ris_" + parser.backend, [path for path, _ in sources], ["mrt_records"], action
        )

    def routes(self) -> None:
        """Normalize the parsed MRT intermediate."""
        if not self.config.parser.persist_mrt_records:
            # A separate CLI invocation must recheck raw hashes and output schemas,
            # not trust the existence of files or an in-memory completion flag.
            for name, checkpoint in self.state.items():
                if name.startswith("parse_routes_") and checkpoint.get("sources") is not None:
                    self.parse_ris([(Path(path), kind) for path, kind in checkpoint["sources"]])
                    return
            self.parse_ris()
            return
        self.stage(
            "routes",
            [self.outputs["mrt_records"]],
            ["routes_clean", "rejected_paths"],
            lambda: preprocess_routes(
                self.outputs["mrt_records"],
                self.outputs["routes_clean"],
                self.outputs["rejected_paths"],
                self.config,
            ),
        )

    def edges(self) -> None:
        """Extract repeated directed observations."""
        self.stage(
            "edges",
            [self.outputs["routes_clean"]],
            ["observed_edges"],
            lambda: {
                "observed_edge_occurrences": build_edges(
                    self.outputs["routes_clean"],
                    self.outputs["observed_edges"],
                    self.config.parser.batch_rows,
                )
            },
        )

    def candidates(self) -> None:
        """Compare to the inferred baseline and retain candidate path evidence."""
        if read_json(self.state_path).get("parse_caida", {}).get("status") == "pending":
            raise PipelineError("CAIDA parsing incomplete; successfully rerun parse caida first")
        self.stage(
            "candidates",
            [self.outputs[key] for key in ["baseline_edges", "observed_edges", "routes_clean"]],
            ["new_link_candidates", "candidate_paths"],
            lambda: detect_candidates(
                self.outputs["baseline_edges"],
                self.outputs["observed_edges"],
                self.outputs["routes_clean"],
                self.outputs["new_link_candidates"],
                self.outputs["candidate_paths"],
                self.config,
            ),
        )

    def finish(self, started: str) -> dict:
        """Write the report and dataset manifest, then validate every output."""
        observe("stage_transition", stage="finish")
        if read_json(self.state_path).get("parse_caida", {}).get("status") == "pending":
            raise PipelineError("CAIDA parsing incomplete; successfully rerun parse caida first")
        ris = self.config.sources.ripe_ris
        # Individual-stage invocations recover their metrics and coverage from checkpoints.
        for checkpoint in self.state.values():
            if configuration_matches(checkpoint.get("signature", {}).get("config"), self.config.model_dump(mode="json")):
                self.metrics.update(checkpoint.get("metrics", {}))
        if not self.coverage:
            self.coverage = read_json(self.interim / "update_coverage.json")
        if not self.raw_sources:
            self.raw_sources = [item["path"] for item in self.inventory() if item["path"].is_file()]
        if self.config.parser.backend == "auto":
            for name in self.state:
                if name.startswith(("parse_ris_", "parse_routes_")):
                    self.parser_backend = name.removeprefix("parse_ris_").removeprefix("parse_routes_")
        report = {
            "status": "success",
            "run_id": self.config.run.run_id,
            "pipeline_version": PIPELINE_VERSION,
            "start_timestamp": started,
            "completion_timestamp": utc_now(),
            "collector": ris.collector,
            "detection_interval": {
                "start": ris.updates_start.isoformat(),
                "end": ris.updates_end.isoformat(),
            },
            "caida_snapshot": str(self.config.sources.caida.snapshot_date),
            "parser_backend": self.parser_backend,
            "expected_update_files": self.coverage.get("expected_files", []),
            "downloaded_update_files": self.coverage.get("present_files", []),
            "missing_update_files": self.coverage.get("missing_files", []),
            "invalid_update_files": self.coverage.get("invalid_files", []),
            "coverage_percentage": self.coverage.get("coverage_percentage"),
            "source_bytes": sum(path.stat().st_size for path in set(self.raw_sources)),
            "warnings": [
                "CAIDA is inferred and incomplete; candidates are not detected hijacks.",
                "Bidirectionality reflects only one collector and the configured batch.",
            ],
            "fatal_errors": [],
        }
        for key in [
            "total_mrt_records",
            "rib_records",
            "update_records",
            "announcements",
            "withdrawals",
            "accepted_paths",
            "rejected_paths",
        ]:
            report[key] = 0
        report["rejection_counts_by_reason"] = {}
        report.update(self.metrics)
        report.update(summarize(self.outputs))
        stages = {
            name: checkpoint["benchmark"] for name, checkpoint in self.state.items()
            if configuration_matches(checkpoint.get("signature", {}).get("config"), self.config.model_dump(mode="json"))
            and "benchmark" in checkpoint
        }
        stages.update(self.benchmarks)
        report["benchmark"] = {
            "stages": stages,
            "source_bytes": report["source_bytes"],
            "output_bytes": sum(report["output_file_sizes"].values()),
            "notes": "Stage wall times include hashing/action/validation before final measurement. "
                     "Reuse has no processing throughput. Output bytes cover Parquet only. "
                     "Restored timings describe the last invocation of each stage, not one global run.",
        }
        write_json(self.report_path, report)
        dataset_manifest(self.outputs, self.manifest_path, self.config)
        validate_outputs(self.outputs, self.manifest_path, self.config)
        return report

    def run(
        self,
        *,
        fixture_caida: Path | None = None,
        fixture_mrt: list[tuple[Path, str]] | None = None,
    ) -> dict:
        """Run all stages; local fixture mode never downloads or simulates production data."""
        started = utc_now()
        try:
            if fixture_caida is None and fixture_mrt is None:
                if self.config.parser.backend == "jsonl":
                    raise PipelineError(
                        "JSONL is a fixture-only backend; select auto/python/cli for a production run"
                    )
                MRTParser(self.config.parser)  # Fail before downloading if no parser is available.
                write_json(
                    self.interim / "source_inventory.json",
                    {
                        "sources": [
                            {**item, "path": str(item["path"].relative_to(self.config.paths.raw))}
                            for item in self.inventory()
                        ]
                    },
                )
                self.download("caida")
                self.download("ris")
                self.validate_raw()
            elif (
                fixture_caida is None
                or fixture_mrt is None
                or self.config.parser.backend != "jsonl"
            ):
                raise PipelineError(
                    "Fixture run requires both explicit inputs and parser.backend=jsonl"
                )
            self.raw_sources.append(
                fixture_caida or self.caida_dir / self.config.sources.caida.relationships_file
            )
            self.parse_caida(fixture_caida)
            self.parse_ris(fixture_mrt)
            self.routes()
            self.edges()
            self.candidates()
            return self.finish(started)
        except Exception as exc:
            write_json(
                self.report_path,
                {
                    "status": "failed",
                    "run_id": self.config.run.run_id,
                    "pipeline_version": PIPELINE_VERSION,
                    "start_timestamp": started,
                    "completion_timestamp": utc_now(),
                    "fatal_errors": [type(exc).__name__ + ": pipeline failed; inspect stage logs"],
                    "coverage": self.coverage,
                    "metrics": self.metrics,
                },
            )
            raise
