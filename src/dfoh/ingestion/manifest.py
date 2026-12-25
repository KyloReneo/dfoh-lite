"""Atomic JSON manifests and streaming SHA-256 checksums."""

import hashlib
import importlib
import json
import os
import random
import tempfile
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

_LOCKS: dict[str, threading.RLock] = {}
_LOCKS_GUARD = threading.Lock()


@contextmanager
def publication_lock(path: Path) -> Iterator[None]:
    """Take a nonblocking exclusive lock. Closing the handle releases it on either OS."""
    with path.open("a+b") as lock:
        if os.name == "nt":
            msvcrt = importlib.import_module("msvcrt")
            lock.seek(0)
            msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            fcntl = importlib.import_module("fcntl")
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def _path_lock(path: Path) -> threading.RLock:
    key = os.path.normcase(str(path.resolve()))
    with _LOCKS_GUARD:
        return _LOCKS.setdefault(key, threading.RLock())


def utc_now() -> str:
    """Return an aware UTC ISO timestamp."""
    return datetime.now(UTC).isoformat()


def sha256_file(path: Path) -> str:
    """Hash a file without loading it into memory."""
    if path.is_dir():
        from dfoh.preprocessing.schemas import dataset_files

        digest = hashlib.sha256()
        for part in dataset_files(path):
            digest.update(part.relative_to(path).as_posix().encode())
            digest.update(sha256_file(part).encode())
        return digest.hexdigest()
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def read_json(path: Path) -> dict[str, Any]:
    """Read an object, returning an empty object only if absent."""
    # Python readers on Windows must not starve this process's rename writer.
    # External processes still require delete-sharing or the bounded retry path.
    with _path_lock(path):
        return json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}


def _replace_with_retry(temporary: Path, destination: Path) -> None:
    """Retry transient Windows sharing/access failures without weakening atomicity."""
    attempts = 8
    deadline = time.monotonic() + 5.0
    for attempt in range(attempts):
        try:
            temporary.replace(destination)
            return
        except OSError as error:
            if getattr(error, "winerror", None) not in {5, 32, 33} or attempt == attempts - 1:
                raise
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise
            time.sleep(min(0.05 * (2**attempt) * random.uniform(0.8, 1.2), 1.0, remaining))


def write_json(path: Path, value: dict[str, Any]) -> None:
    """Serialize same-process writers; retain the previous JSON until replacement.

    Only this invocation's unique temporary is eligible for cleanup. Unknown
    crash-orphan temps are deliberately left alone: another process may own them.
    """
    with _path_lock(path):
        path.parent.mkdir(parents=True, exist_ok=True)
        text = json.dumps(value, indent=2, sort_keys=True, default=str) + "\n"
        expected = json.loads(text)
        descriptor, name = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
        temporary = Path(name)
        try:
            with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as handle:
                handle.write(text)
                handle.flush()
                os.fsync(handle.fileno())
            _replace_with_retry(temporary, path)
            if read_json(path) != expected:
                raise ValueError(f"JSON replacement verification failed: {path}")
        finally:
            # Never mask the real replacement error with a temp cleanup error.
            with suppress(OSError):
                temporary.unlink(missing_ok=True)
