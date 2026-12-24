import io
import json
import signal
from pathlib import Path

import pytest
from rich.console import Console

from dfoh.config import load_config
from dfoh.deployment import cancellation_signals, preflight
from dfoh.ingestion.manifest import read_json
from dfoh.monitoring import RunMonitor


def test_external_data_root_opt_in(tmp_path, monkeypatch):
    monkeypatch.delenv("DFOH_DATA_ROOT", raising=False)
    original = load_config(Path("configs/server.yaml"))
    monkeypatch.setenv("DFOH_DATA_ROOT", str(tmp_path))
    config = load_config(Path("configs/server.yaml"))
    assert config.paths.raw == tmp_path / "raw"
    assert config.run == original.run
    monkeypatch.setenv("DFOH_DATA_ROOT", "relative/not-allowed")
    with pytest.raises(ValueError, match="absolute"):
        load_config(Path("configs/server.yaml"))


@pytest.mark.parametrize("sig", [signal.SIGTERM, signal.SIGINT])
def test_signals_use_cancelled_status_and_restore_handlers(tmp_path, sig):
    previous = signal.getsignal(sig)
    monitor = RunMonitor(tmp_path, "server-fixture")
    monitor.live.console = Console(file=io.StringIO(), force_terminal=False)
    with pytest.raises(KeyboardInterrupt), cancellation_signals(), monitor:
        signal.raise_signal(sig)
    assert signal.getsignal(sig) == previous
    assert read_json(tmp_path / "run_status.json")["status"] == "CANCELLED"
    assert "cancelled" in (tmp_path / "events.jsonl").read_text()


def test_preflight_has_no_production_outputs(tmp_path, monkeypatch):
    from pathlib import Path
    monkeypatch.delenv("DFOH_DATA_ROOT", raising=False)
    result = preflight(Path.cwd(), Path("configs/server.yaml"), tmp_path)
    assert result["status"] in {"READY", "BLOCKED"}
    assert result["limits"]["workers"] == 1
    assert result["limits"]["minimum_disk_reserve_bytes"] == 8 * 1024**3
    assert list(tmp_path.iterdir()) == []
    assert json.dumps(result)