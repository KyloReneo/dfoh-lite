"""Explicit workspace selection and safe resolution of relocated data references."""

import os
from pathlib import Path, PureWindowsPath

from dfoh.exceptions import PipelineError


def workspace_root(value: Path | None = None) -> Path:
    """Never assume a username/drive; explicit option then environment then cwd."""
    return (value or Path(os.environ.get("DFOH_ROOT", Path.cwd()))).expanduser().resolve()


def manifest_reference(value: str, manifest: Path, *, root: Path | None = None) -> Path:
    """Resolve existing provenance without rewriting it or searching by basename.

    Relocated legacy absolute references may only rebase their exact data/ suffix
    into the selected workspace (or a workspace ancestor of the manifest).
    Callers must still verify the recorded checksum before consuming the data.
    """
    windows = PureWindowsPath(value)
    normalized = Path(value.replace("\\", "/"))
    absolute = normalized.is_absolute() or windows.is_absolute()
    if not absolute:
        target = (manifest.resolve().parent / normalized).resolve()
        return target
    if normalized.is_absolute() and normalized.exists():
        return normalized.resolve()
    parts = normalized.parts
    if "data" not in parts or ".." in parts:
        raise PipelineError(f"Missing absolute manifest reference; supply the original data: {value}")
    suffix = Path(*parts[parts.index("data"):])
    bases = [workspace_root(root)] if root is not None or os.environ.get("DFOH_ROOT") else []
    bases += [p.parent for p in manifest.resolve().parents if p.name == "data"]
    candidates = {str((base / suffix).resolve()): (base / suffix).resolve() for base in bases}
    found = [p for p in candidates.values() if p.exists()]
    if len(found) != 1:
        raise PipelineError(f"Cannot uniquely resolve relocated manifest reference: {value}")
    return found[0]