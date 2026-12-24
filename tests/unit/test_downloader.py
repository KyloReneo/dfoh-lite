import bz2
import gzip

import pytest
import requests
import responses

from dfoh.config import DownloadConfig
from dfoh.exceptions import DownloadError
from dfoh.ingestion.downloader import Downloader, existing_valid, verify_compression
from dfoh.ingestion.manifest import read_json, sha256_file

URL = "https://example.org/source.gz"


@pytest.fixture
def http(monkeypatch):
    # responses intercepts send; restore request deliberately for mocked HTTP only.
    monkeypatch.setattr(
        requests.sessions.Session,
        "request",
        requests.sessions.Session.__dict__.get("_original_request", ORIGINAL_REQUEST),
    )
    with responses.RequestsMock() as mock:
        yield mock


# Capture before the autouse network guard is applied.
ORIGINAL_REQUEST = requests.sessions.Session.request


def test_stream_reuse_manifest(tmp_path, http):
    payload = gzip.compress(b"real-looking fixture bytes")
    http.get(URL, body=payload)
    path = tmp_path / "source.gz"
    downloader = Downloader(DownloadConfig(backoff_seconds=0, chunk_size_bytes=3))
    first = downloader.download(URL, path)
    assert first.sha256 == sha256_file(path)
    assert first.byte_size == len(payload)
    assert first.http_status == 200
    assert read_json(tmp_path / "manifest.json")["files"][path.name]["original_url"] == URL
    assert downloader.download(URL, path) == first
    assert len(http.calls) == 1
    path.write_bytes(gzip.compress(b"tampered"))
    with pytest.raises(DownloadError, match="force-download"):
        downloader.download(URL, path)
    http.get(URL, body=payload)
    downloader.download(URL, path, force=True)
    assert path.read_bytes() == payload
    assert not path.with_name(path.name + ".part").exists()


def test_retry_503(tmp_path, http):
    http.get(URL, status=503)
    http.get(URL, body=gzip.compress(b"ok"))
    Downloader(DownloadConfig(backoff_seconds=0)).download(URL, tmp_path / "source.gz")
    assert len(http.calls) == 2


def test_no_retry_404(tmp_path, http):
    http.get(URL, status=404)
    with pytest.raises(DownloadError, match="404"):
        Downloader(DownloadConfig()).download(URL, tmp_path / "source.gz")
    assert len(http.calls) == 1
    assert not (tmp_path / "source.gz.part").exists()


@pytest.mark.parametrize(
    "failure",
    [requests.Timeout(), requests.ConnectionError(), requests.exceptions.ChunkedEncodingError()],
)
def test_exhaustion(tmp_path, http, failure):
    http.get(URL, body=failure)
    with pytest.raises(DownloadError, match="Retries exhausted"):
        Downloader(DownloadConfig(retries=1, backoff_seconds=0)).download(
            URL, tmp_path / "source.gz"
        )
    assert len(http.calls) == 2
    assert not list(tmp_path.glob("*.part"))


@pytest.mark.parametrize("payload", [b"", b"not gzip", gzip.compress(b"ok")[:-4]])
def test_corruption(tmp_path, http, payload):
    http.get(URL, body=payload)
    with pytest.raises(DownloadError):
        Downloader(DownloadConfig()).download(URL, tmp_path / "source.gz")
    assert not (tmp_path / "source.gz").exists()
    assert not list(tmp_path.glob("*.part"))


def test_validation(tmp_path):
    path = tmp_path / "source.bz2"
    path.write_bytes(bz2.compress(b"hello"))
    verify_compression(path)
    entry = {"byte_size": path.stat().st_size, "sha256": sha256_file(path), "original_url": URL}
    assert existing_valid(path, entry)
    assert not existing_valid(path, entry, "https://other.org/")
    assert not existing_valid(path, entry | {"sha256": "0" * 64})
    with pytest.raises(DownloadError, match="HTTPS"):
        Downloader(DownloadConfig()).download("http://example.org/", path)
