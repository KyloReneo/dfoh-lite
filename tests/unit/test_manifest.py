import json
from pathlib import Path

import pytest

from dfoh.ingestion import manifest


def _access_denied(path: Path) -> PermissionError:
    error = PermissionError(13, "Access is denied", str(path))
    error.winerror = 5
    return error


@pytest.mark.parametrize("code", [5, 32, 33])
def test_write_json_retries_transient_windows_replace_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, code: int
) -> None:
    destination = tmp_path / "checkpoint.json"
    original_replace = Path.replace
    attempts = 0

    def replace(source: Path, target: Path) -> Path:
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            error = _access_denied(target)
            error.winerror = code
            raise error
        return original_replace(source, target)

    monkeypatch.setattr(Path, "replace", replace)
    monkeypatch.setattr(manifest.time, "sleep", lambda _: None)

    manifest.write_json(destination, {"committed_offset": 42})

    assert attempts == 3
    assert json.loads(destination.read_text(encoding="utf-8")) == {
        "committed_offset": 42
    }
    assert not destination.with_name("checkpoint.json.tmp").exists()
    assert not list(tmp_path.glob("*.tmp"))


def test_writers_serialized_and_readers_always_valid(tmp_path, monkeypatch):
    import threading
    import time
    from concurrent.futures import ThreadPoolExecutor

    path = tmp_path / "checkpoint.json"
    manifest.write_json(path, {"writer": -1, "data": "x" * 10000})
    replace = Path.replace
    active = 0
    peak = 0
    names = []
    guard = threading.Lock()
    stop = threading.Event()
    errors = []

    def slow_replace(source, target):
        nonlocal active, peak
        with guard:
            active += 1
            peak = max(peak, active)
            names.append(source.name)
        try:
            time.sleep(0.005)
            return replace(source, target)
        finally:
            with guard:
                active -= 1

    def reader():
        while not stop.is_set():
            try:
                assert len(manifest.read_json(path)["data"]) == 10000
            except PermissionError:
                # A read handle may briefly conflict on Windows; never invalid JSON.
                pass
            except Exception as error:
                errors.append(error)

    monkeypatch.setattr(Path, "replace", slow_replace)
    thread = threading.Thread(target=reader)
    thread.start()
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            list(pool.map(lambda n: manifest.write_json(path, {"writer": n, "data": "x" * 10000}), range(12)))
    finally:
        stop.set()
        thread.join()
    assert peak == 1
    assert len(set(names)) == 12
    assert not errors
    assert not list(tmp_path.glob("*.tmp"))


def test_non_windows_error_not_retried(tmp_path, monkeypatch):
    attempts = []

    def fail(*args):
        attempts.append(1)
        raise OSError("disk failure")

    monkeypatch.setattr(Path, "replace", fail)
    with pytest.raises(OSError, match="disk failure"):
        manifest.write_json(tmp_path / "checkpoint.json", {})
    assert len(attempts) == 1


def test_write_json_preserves_checkpoint_after_persistent_replace_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    destination = tmp_path / "checkpoint.json"
    destination.write_text('{"committed_offset": 41}\n', encoding="utf-8")
    attempts = 0

    def replace(_: Path, target: Path) -> Path:
        nonlocal attempts
        attempts += 1
        raise _access_denied(target)

    monkeypatch.setattr(Path, "replace", replace)
    monkeypatch.setattr(manifest.time, "sleep", lambda _: None)

    with pytest.raises(PermissionError, match="Access is denied"):
        manifest.write_json(destination, {"committed_offset": 42})

    assert attempts == 8
    assert destination.read_text(encoding="utf-8") == '{"committed_offset": 41}\n'
    assert not destination.with_name("checkpoint.json.tmp").exists()


def test_backoff_budget_and_unowned_temp_preserved(tmp_path, monkeypatch):
    destination = tmp_path / "checkpoint.json"
    orphan = tmp_path / ".checkpoint.json.other-owner.tmp"
    orphan.write_text("owned elsewhere")
    clock = [0.0]
    delays = []

    def sleep(delay):
        delays.append(delay)
        clock[0] += delay

    def fail(source, target):
        raise _access_denied(target)

    monkeypatch.setattr(manifest.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(manifest.time, "sleep", sleep)
    monkeypatch.setattr(Path, "replace", fail)
    with pytest.raises(PermissionError):
        manifest.write_json(destination, {})
    assert sum(delays) <= 5
    assert len(delays) <= 7
    assert all(0 < delay <= 1 for delay in delays)
    assert orphan.read_text() == "owned elsewhere"
