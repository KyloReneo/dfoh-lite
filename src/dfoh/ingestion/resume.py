"""Durable per-source batches; private parts never publish the final dataset."""

import hashlib
import json
from collections import Counter
from collections.abc import Callable
from contextlib import suppress
from itertools import islice
from pathlib import Path
from typing import Any

import pyarrow as pa

from dfoh.config import Config, legacy_configuration, metadata_matches
from dfoh.constants import PIPELINE_VERSION
from dfoh.exceptions import PipelineError
from dfoh.ingestion.manifest import read_json, sha256_file, write_json
from dfoh.ingestion.mrt_parser import MRTParser
from dfoh.monitoring import DEFER_COMMITS, committed, observe
from dfoh.preprocessing.routes import preprocess_routes
from dfoh.preprocessing.schemas import (
    MRT,
    REJECTED,
    ROUTES,
    iter_rows,
    validate_parquet,
    write_rows,
)


class SourceBatches:
    """The ledger, not filenames or monitoring, decides which work is committed."""

    def __init__(
        self, root: Path, source: Path, kind: str, config: Config, backend: str,
        *, schemas: dict[str, pa.Schema] | None = None, transform: Callable | None = None,
        max_elements: int = 0, identity_extra: dict | None = None,
    ):
        self.source, self.kind, self.config = source, kind, config
        key = hashlib.sha256(str(source.resolve()).encode()).hexdigest()
        self.directory = root / key
        self.path = self.directory / "checkpoint.json"
        self.transform = transform
        self.max_elements = max_elements
        self.schemas = schemas if schemas is not None else ({"mrt_records": MRT} if config.parser.persist_mrt_records else {
            "routes_clean": ROUTES, "rejected_paths": REJECTED,
        })
        payload: dict[str, Any] = {"config": config.model_dump(mode="json"), "backend": backend,
                   "pipeline": PIPELINE_VERSION,
                   "schemas": {name: expected.serialize().to_pybytes().hex()
                               for name, expected in self.schemas.items()}}
        self.identity = {
            "source_path": str(source.resolve()), "source_sha256": sha256_file(source),
            "record_type": kind, "batch_size": config.parser.batch_rows,
            "config_schema_fingerprint": hashlib.sha256(
                json.dumps(payload, sort_keys=True).encode()).hexdigest(),
        }
        if identity_extra is not None:
            self.identity["mode_identity"] = identity_extra
        self.legacy_identity = None
        legacy = legacy_configuration(payload["config"])
        if legacy is not None:
            legacy_payload = payload | {"config": legacy}
            self.legacy_identity = self.identity | {"config_schema_fingerprint": hashlib.sha256(
                json.dumps(legacy_payload, sort_keys=True).encode()).hexdigest()}
        self.state: dict[str, Any] = read_json(self.path)
        if self.state:
            recorded = {key: self.state.get(key) for key in self.identity}
            if not (metadata_matches(recorded, self.identity)
                    or (self.legacy_identity is not None and metadata_matches(recorded, self.legacy_identity))):
                raise PipelineError(f"Resume fingerprint changed: {source.name}")
            # Keep persisted legacy identity intact on subsequent state writes.
            self.identity = recorded
            self.validate()
        else:
            self.state = dict(self.identity, last_committed_batch=0, processed_element_offset=0,
                              parts=[], metrics={}, status="RUNNING")

    def validate(self) -> None:
        number = self.state.get("last_committed_batch")
        offset = self.state.get("processed_element_offset")
        parts = self.state.get("parts")
        if (type(number) is not int or type(offset) is not int or number < 0 or offset < 0
                or self.state.get("status") not in {"RUNNING", "CANCELLED", "FAILED", "COMPLETE"}
                or not isinstance(parts, list) or len(parts) != number * len(self.schemas)
                or (number == 0 and offset != 0)
                or (number > 0 and not (number - 1) * self.config.parser.batch_rows < offset
                    <= number * self.config.parser.batch_rows)
                or (self.max_elements and offset > self.max_elements)):
            raise PipelineError("Invalid checkpoint batch/offset ledger")
        expected_paths = {
            str((self.directory / f"batch-{batch:08d}-{name}.parquet").resolve()): name
            for batch in range(1, number + 1) for name in self.schemas
        }
        if len({part.get("path") for part in parts}) != len(parts):
            raise PipelineError("Duplicate checkpoint part paths")
        for part in self.state["parts"]:
            path = Path(part["path"])
            if expected_paths.get(str(path.resolve())) != part.get("output"):
                raise PipelineError("Invalid checkpoint part batch/output")
            if not path.resolve().is_relative_to(self.directory.resolve()):
                raise PipelineError("Unsafe checkpoint part path")
            try:
                valid = (path.stat().st_size == part["size_bytes"]
                         and sha256_file(path) == part["sha256"]
                         and validate_parquet(path, self.schemas[part["output"]],
                                              self.config.parser.batch_rows) == part["rows"])
            except Exception as exc:
                raise PipelineError(f"Invalid committed part: {path}") from exc
            if not valid:
                raise PipelineError(f"Invalid committed part: {path}")

    def run(self, parser: MRTParser) -> dict:
        if self.state["status"] == "COMPLETE":
            return self.state
        self.state["status"] = "RUNNING"
        arguments = (self.source, self.config.sources.ripe_ris.collector, self.kind)
        stream = None
        try:
            write_json(self.path, self.state)
            offset = self.state["processed_element_offset"]
            number = self.state["last_committed_batch"]
            observe("stage_transition", stage="replay" if offset else "processing",
                    phase="replay" if offset else "processing", replay_target=offset if offset else None,
                    committed_batch=number, committed_part=number, committed_offset=offset,
                    resumable_batch=number + 1, processed_elements=offset, source_file=self.source.name)
            stream = (parser.records(*arguments, skip=self.state["processed_element_offset"])
                      if self.state["processed_element_offset"] else parser.records(*arguments))
            while True:
                remaining = (self.max_elements - self.state["processed_element_offset"]
                             if self.max_elements else self.config.parser.batch_rows)
                if remaining <= 0:
                    break
                batch = [record.model_dump() | {"source_sha256": self.identity["source_sha256"]}
                         for record in islice(stream, min(self.config.parser.batch_rows, remaining))]
                if offset:
                    observe("stage_transition", stage="processing", phase="processing",
                            processed_elements=self.state["processed_element_offset"],
                            source_file=self.source.name)
                    offset = 0
                if not batch:
                    break
                number = self.state["last_committed_batch"] + 1
                outputs = {name: self.directory / f"batch-{number:08d}-{name}.parquet"
                           for name in self.schemas}
                # Any files at this number are uncommitted crash orphans, never ledger parts.
                token = DEFER_COMMITS.set(True)
                metrics: dict
                try:
                    if self.transform is not None:
                        metrics = self.transform(batch, outputs, self.state)
                    elif self.config.parser.persist_mrt_records:
                        write_rows(outputs["mrt_records"], batch, MRT, self.config.parser.batch_rows)
                        metrics = {"parsed_mrt_records": len(batch)}
                    else:
                        metrics = preprocess_routes(batch, outputs["routes_clean"],
                                                    outputs["rejected_paths"], self.config)
                finally:
                    DEFER_COMMITS.reset(token)
                parts = [{"path": str(path.resolve()), "output": name,
                          "rows": validate_parquet(path, self.schemas[name], self.config.parser.batch_rows),
                          "size_bytes": path.stat().st_size, "sha256": sha256_file(path)}
                         for name, path in outputs.items()]
                previous_metrics = dict(self.state["metrics"])
                reasons: Counter = Counter(previous_metrics.pop("rejection_counts_by_reason", {}))
                totals: Counter = Counter(previous_metrics)
                reasons.update(metrics.pop("rejection_counts_by_reason", {}))
                totals.update(metrics)
                merged: dict = dict(totals)
                if self.transform is not None or not self.config.parser.persist_mrt_records:
                    merged["rejection_counts_by_reason"] = dict(reasons)
                next_state = self.state | {
                    "last_committed_batch": number,
                    "processed_element_offset": self.state["processed_element_offset"] + len(batch),
                    "parts": self.state["parts"] + parts, "metrics": merged,
                }
                write_json(self.path, next_state)
                self.state = next_state
                observe(processed_elements=self.state["processed_element_offset"], source_file=self.source.name,
                        committed_batch=number, committed_part=number,
                        committed_offset=self.state["processed_element_offset"], resumable_batch=number + 1)
                for path in outputs.values():
                    committed(path)
            self.state["status"] = "COMPLETE"
            write_json(self.path, self.state)
        except BaseException as exc:
            failure = {"attempted_path": str(self.path.resolve()),
                       "windows_error_code": getattr(exc, "winerror", None), "error": str(exc)}
            observe("cancelled" if isinstance(exc, KeyboardInterrupt) else "failed",
                    status="CANCELLED" if isinstance(exc, KeyboardInterrupt) else "FAILED", **failure)
            # Reload in case interruption occurred just after the atomic ledger rename.
            with suppress(Exception):
                self.state = read_json(self.path)
                self.state["status"] = "CANCELLED" if isinstance(exc, KeyboardInterrupt) else "FAILED"
                self.state["failure"] = failure
                write_json(self.path, self.state)
            # Independent failure record remains available if the checkpoint itself is locked.
            with suppress(Exception):
                write_json(self.directory / "checkpoint_failure.json", {
                    "status": "CANCELLED" if isinstance(exc, KeyboardInterrupt) else "FAILED", **failure})
            raise
        finally:
            if stream is not None:
                stream.close()
        return self.state


def parse_sources(sources: list[tuple[Path, str]], config: Config, parser: MRTParser,
                  root: Path, outputs: dict[str, Path]) -> dict:
    """Validate all ledgers before doing work; publish only after every source is complete."""
    request = {"config": config.model_dump(mode="json"),
               "sources": [[str(path.resolve()), kind] for path, kind in sources]}
    previous = read_json(root / "request.json")
    if previous and not metadata_matches(previous, request):
        raise PipelineError("Resume configuration or source set changed")
    if len({str(path.resolve()) for path, _ in sources}) != len(sources):
        raise PipelineError("Duplicate MRT source paths")
    ledgers = [SourceBatches(root, source, kind, config, parser.backend) for source, kind in sources]
    if not previous:
        write_json(root / "request.json", request)
    states = [ledger.run(parser) for ledger in ledgers]
    names = ledgers[0].schemas if ledgers else ({"mrt_records": MRT} if config.parser.persist_mrt_records
                                              else {"routes_clean": ROUTES, "rejected_paths": REJECTED})
    for name, expected in names.items():
        rows = (row for state in states for part in state["parts"] if part["output"] == name
                for row in iter_rows(Path(part["path"]), config.parser.batch_rows))
        write_rows(outputs[name], rows, expected, config.parser.batch_rows)
    metrics: Counter = Counter()
    reasons: Counter = Counter()
    for state in states:
        values = dict(state["metrics"])
        reasons.update(values.pop("rejection_counts_by_reason", {}))
        metrics.update(values)
    if not config.parser.persist_mrt_records:
        return dict(metrics) | {"rejection_counts_by_reason": dict(reasons),
                                "parsed_mrt_records": metrics["total_mrt_records"]}
    return dict(metrics)