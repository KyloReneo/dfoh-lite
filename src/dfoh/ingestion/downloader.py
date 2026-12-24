"""Verified, restart-safe HTTP downloads with bounded transient retries."""

import bz2
import gzip
import logging
import os
import time
from datetime import UTC, datetime
from pathlib import Path

import requests

from dfoh.config import DownloadConfig
from dfoh.constants import RETRY_HTTP_STATUSES
from dfoh.exceptions import DownloadError
from dfoh.ingestion.manifest import read_json, sha256_file, write_json
from dfoh.models import SourceEntry
from dfoh.monitoring import observe

LOG = logging.getLogger(__name__)


def verify_compression(path: Path, filename: str | None = None) -> None:
    """Read through compressed content, checking CRC/truncation and nonzero size."""
    if not path.stat().st_size:
        raise DownloadError(f"Empty source: {path.name}")
    name = filename or path.name
    opener = gzip.open if name.endswith(".gz") else bz2.open if name.endswith(".bz2") else None
    if opener:
        try:
            with opener(path, "rb") as handle:
                while handle.read(1024 * 1024):
                    pass
        except (OSError, EOFError) as exc:
            raise DownloadError(f"Corrupt compressed source: {name}") from exc


def existing_valid(path: Path, entry: dict, url: str | None = None) -> bool:
    """Verify manifest identity, size, hash, and compressed integrity."""
    if not path.is_file() or not entry:
        return False
    if url is not None and entry.get("original_url") != url:
        return False
    if path.stat().st_size != entry.get("byte_size") or sha256_file(path) != entry.get("sha256"):
        return False
    try:
        verify_compression(path)
    except DownloadError:
        return False
    return True


class Downloader:
    """Download one file at a time; no source content is fabricated."""

    def __init__(self, config: DownloadConfig):
        self.config = config
        self.session = requests.Session()
        self.session.headers["User-Agent"] = config.user_agent

    def download(self, url: str, path: Path, force: bool = False) -> SourceEntry:
        """Reuse verified files or atomically download, then update provenance."""
        observe(source_file=path.name)
        if not url.startswith("https://"):
            raise DownloadError("Source URL must use HTTPS")
        path.parent.mkdir(parents=True, exist_ok=True)
        manifest_path = path.parent / "manifest.json"
        manifest = read_json(manifest_path)
        entries = manifest.setdefault("files", {})
        if path.exists():
            valid = existing_valid(path, entries.get(path.name, {}), url)
            if valid and self.config.skip_existing_valid_files and not force:
                LOG.info("download reuse %s", path.name)
                return SourceEntry.model_validate(entries[path.name])
            if not valid and not force:
                raise DownloadError(
                    f"Unverified or corrupt {path.name}; rerun with --force-download"
                )
        temporary = path.with_name(path.name + ".part")
        try:
            for attempt in range(self.config.retries + 1):
                try:
                    with self.session.get(
                        url, stream=True, timeout=self.config.timeout_seconds
                    ) as response:
                        if response.status_code in RETRY_HTTP_STATUSES:
                            raise requests.ConnectionError(f"Temporary HTTP {response.status_code}")
                        if response.status_code != 200:
                            raise DownloadError(f"HTTP {response.status_code}: {url}")
                        if not response.url.startswith("https://"):
                            raise DownloadError("Refusing HTTPS downgrade redirect")
                        with temporary.open("wb") as handle:
                            for chunk in response.iter_content(self.config.chunk_size_bytes):
                                if chunk:
                                    handle.write(chunk)
                            handle.flush()
                            os.fsync(handle.fileno())
                        verify_compression(temporary, path.name)
                        entry = SourceEntry(
                            original_url=url,
                            local_path=path.name,
                            byte_size=temporary.stat().st_size,
                            sha256=sha256_file(temporary),
                            download_timestamp=datetime.now(UTC),
                            http_status=response.status_code,
                        )
                    temporary.replace(path)
                    entries[path.name] = entry.model_dump(mode="json")
                    write_json(manifest_path, manifest)
                    LOG.info("download complete %s bytes=%d", path.name, entry.byte_size)
                    return entry
                except (
                    requests.Timeout,
                    requests.ConnectionError,
                    requests.exceptions.ChunkedEncodingError,
                ) as exc:
                    temporary.unlink(missing_ok=True)
                    if attempt == self.config.retries:
                        raise DownloadError(
                            f"Retries exhausted: {url}: {type(exc).__name__}"
                        ) from exc
                    observe("retry", attempt=attempt + 1, source_file=path.name)
                    time.sleep(self.config.backoff_seconds * 2**attempt)
            raise AssertionError("unreachable")
        finally:
            temporary.unlink(missing_ok=True)
