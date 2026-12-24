"""Streaming adapters for BGPKIT Python, CLI, and explicit test JSONL.

Upstream exposes the same per-prefix element through two different dialects:

* ``pybgpkit-parser`` (``Elem.to_dict()``): ``elem_type`` is ``"A"``/``"W"``
  and ``as_path`` is a plain space-separated string.
* the Rust CLI (``--json``): serde renames the element type to ``type`` with
  the lowercase value ``"announce"``/``"withdraw"``, and ``as_path`` is a JSON
  array of ASNs (simplified form) or of segment objects (verbose form).

Both dialects are normalized here, so downstream code never sees backend types.
"""

import importlib
import json
import shutil
import subprocess
import tempfile
from collections.abc import Generator
from datetime import UTC, datetime
from pathlib import Path

from dfoh.config import ParserConfig
from dfoh.exceptions import ParserUnavailable, PipelineError
from dfoh.models import MRTRecord

ANNOUNCE_LABELS = {"a", "announce", "announcement"}
WITHDRAW_LABELS = {"w", "withdraw", "withdrawal"}


def element_type(item: dict) -> str:
    """Return 'announcement' or 'withdrawal' for either upstream dialect."""
    raw = item.get("elem_type", None)
    if raw is None:
        raw = item.get("type", None)
    label = str(raw).strip().lower()
    if label in ANNOUNCE_LABELS:
        return "announcement"
    if label in WITHDRAW_LABELS:
        return "withdrawal"
    raise PipelineError(f"Unsupported BGPKIT elem_type: {raw!r}")


def render_prefix(value: object) -> str:
    """Return the CIDR text of a prefix, tolerating ADD-PATH object form."""
    if isinstance(value, dict):
        value = value.get("prefix", None)
    if not isinstance(value, str):
        raise PipelineError(f"Unsupported BGPKIT prefix: {value!r}")
    return value


def _render_segment(segment: dict) -> str:
    """Render one verbose AS path segment into the plain text policy form."""
    kind = str(segment.get("ty", "")).strip().upper()
    values = segment.get("values") or []
    if kind == "AS_SEQUENCE":
        return " ".join(str(value) for value in values)
    if kind == "AS_SET":
        return "{" + ",".join(str(value) for value in values) + "}"
    if kind == "AS_CONFED_SEQUENCE":
        return "(" + " ".join(str(value) for value in values) + ")"
    if kind == "AS_CONFED_SET":
        return "({" + ",".join(str(value) for value in values) + "})"
    raise PipelineError(f"Unsupported BGPKIT AS path segment: {segment!r}")


def render_as_path(value: object) -> str | None:
    """Render an upstream AS path into the plain text form used by the policy.

    AS sets and confederations keep explicit markers so that the AS-path policy
    still rejects them. A confederation set keeps both markers, so it is
    rejected as well; both rejections are unconditional.
    """
    if value is None:
        return None
    if isinstance(value, str):
        return value
    if not isinstance(value, list):
        raise PipelineError(f"Unsupported BGPKIT as_path: {value!r}")
    parts: list[str] = []
    for element in value:
        if isinstance(element, bool):
            raise PipelineError(f"Unsupported BGPKIT as_path element: {element!r}")
        if isinstance(element, int):
            parts.append(str(element))
        elif isinstance(element, list):
            parts.append("{" + ",".join(str(item) for item in element) + "}")
        elif isinstance(element, dict):
            parts.append(_render_segment(element))
        else:
            raise PipelineError(f"Unsupported BGPKIT as_path element: {element!r}")
    return " ".join(part for part in parts if part)


def normalize_bgpkit(item: dict, source: Path, collector: str, record_type: str) -> MRTRecord:
    """Map a BGPKIT Elem without exposing backend types downstream."""
    message_type = element_type(item)
    if record_type not in {"rib", "update"}:
        raise PipelineError("record_type must be rib or update")
    return MRTRecord(
        event_time=datetime.fromtimestamp(float(item["timestamp"]), UTC),
        collector=collector,
        record_type="rib" if record_type == "rib" else "update",
        message_type=message_type,
        peer_asn=item.get("peer_asn"),
        peer_ip=item.get("peer_ip"),
        prefix=render_prefix(item["prefix"]),
        as_path_raw=render_as_path(item.get("as_path")),
        next_hop=item.get("next_hop"),
        source_file=source.name,
    )


class MRTParser:
    """Resolve one parser backend and stream local, previously verified files."""

    def __init__(self, config: ParserConfig):
        self.config = config
        self.backend = config.backend
        self.module = None
        if self.backend in {"auto", "python"}:
            try:
                self.module = importlib.import_module("pybgpkit_parser")
                self.backend = "python"
            except ImportError as exc:
                if self.backend == "python":
                    raise ParserUnavailable(
                        "backend=python import=pybgpkit_parser; install: pip install -e '.[bgpkit]' or select --parser-backend cli"
                    ) from exc
                self.backend = "cli"
        if self.backend == "cli" and not shutil.which(config.bgpkit_command):
            raise ParserUnavailable(
                f"backend={config.backend}->cli executable={config.bgpkit_command!r} missing; "
                "install BGPKIT CLI: cargo install bgpkit-parser --features cli; "
                "set parser.bgpkit_command to its executable, or pip install -e '.[bgpkit]'"
            )

    def records(self, source: Path, collector: str, record_type: str, skip: int = 0) -> Generator[MRTRecord, None, None]:
        """Yield normalized records; fixture backend must be selected explicitly."""
        if skip < 0 or record_type not in {"rib", "update"}:
            raise PipelineError("Require nonnegative skip and record_type rib/update")
        if self.backend == "jsonl":
            with source.open(encoding="utf-8") as handle:
                for line in handle:
                    if line.strip():
                        if skip:
                            skip -= 1
                            continue
                        item = json.loads(line)
                        item.update(
                            source_file=source.name, collector=collector, record_type=record_type
                        )
                        yield MRTRecord.model_validate(item)
        elif self.backend == "python":
            assert self.module is not None
            for elem in self.module.Parser(url=str(source.resolve())):
                if skip:
                    skip -= 1
                    continue
                yield normalize_bgpkit(elem.to_dict(), source, collector, record_type)
        else:
            # stderr goes to a bounded-on-disk temporary stream, avoiding pipe deadlock.
            with tempfile.TemporaryFile(mode="w+b") as errors:
                process = subprocess.Popen(
                    [self.config.bgpkit_command, "--json", str(source.resolve())],
                    stdout=subprocess.PIPE,
                    stderr=errors,
                    text=True,
                    encoding="utf-8",
                )
                try:
                    assert process.stdout is not None
                    for line in process.stdout:
                        if line.strip():
                            if skip:
                                skip -= 1
                                continue
                            yield normalize_bgpkit(json.loads(line), source, collector, record_type)
                    if process.wait() != 0:
                        raise PipelineError(
                            f"BGPKIT CLI failed on {source.name}; exit={process.returncode}"
                        )
                finally:
                    if process.stdout:
                        process.stdout.close()
                    if process.poll() is None:
                        process.kill()
                    process.wait()
        if skip:
            raise PipelineError("Committed element offset exceeds parsed source length")
