"""Setup contract checks and Linux-only early failure tests; no installation."""

import os
import platform
import subprocess
import tomllib
from pathlib import Path

import pytest

from dfoh.config import load_config

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts/setup_linux.sh"


def test_setup_is_venv_only_and_reuses_preflight():
    text = SCRIPT.read_text()
    assert "sudo" not in text
    assert '"$PYTHON" -m venv .venv' in text
    assert '"$VENV_PYTHON" -m pip --isolated install' in text
    assert "'.[dev,bgpkit]'" in text
    assert 'scripts/server_preflight.py"' in text
    assert all(name in text for name in ("pybgpkit_parser", "pyarrow", "duckdb", "networkx", "pydantic", "ijson", "psutil"))
    assert "sys.version_info[:2] == (3,12)" in text
    assert b"\r\n" not in SCRIPT.read_bytes()
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())
    assert project["project"]["requires-python"] == ">=3.11"
    assert "networkx>=3.2" in project["project"]["optional-dependencies"]["dev"]


def test_server_config_external_root_and_bounded_window(tmp_path, monkeypatch):
    monkeypatch.setenv("DFOH_DATA_ROOT", str(tmp_path))
    cfg = load_config(ROOT / "configs/server.yaml")
    assert cfg.paths.raw == tmp_path / "raw"
    assert cfg.paths.interim == tmp_path / "interim"
    assert cfg.paths.processed == tmp_path / "processed"
    assert cfg.parser.batch_rows == 10000 and cfg.parser.backend == "python"
    assert (cfg.sources.ripe_ris.updates_end - cfg.sources.ripe_ris.updates_start).total_seconds() == 1800
    assert cfg.sources.ripe_ris.historical_update_days == 0


@pytest.mark.skipif(platform.system() != "Linux", reason="Bash execution requires Linux")
def test_bash_syntax_help_and_missing_python(tmp_path):
    subprocess.run(["bash", "-n", str(SCRIPT)], check=True)
    help_result = subprocess.run(["bash", str(SCRIPT), "--help"], capture_output=True, text=True, check=True)
    assert "Python 3.12" in help_result.stdout
    env = dict(os.environ, PYTHON312=str(tmp_path / "missing-python3.12"))
    result = subprocess.run(["bash", str(SCRIPT)], env=env, capture_output=True, text=True, check=False)
    assert result.returncode != 0 and "Python 3.12 is unavailable" in result.stderr


@pytest.mark.skipif(platform.system() != "Linux", reason="Bash execution requires Linux")
def test_wrong_python_fails_before_venv(tmp_path):
    fake = tmp_path / "python3.12"
    fake.write_text("#!/bin/sh\necho 'Require 64-bit Python 3.12' >&2\nexit 1\n")
    fake.chmod(0o755)
    result = subprocess.run(["bash", str(SCRIPT)], env=dict(os.environ, PYTHON312=str(fake)),
                            capture_output=True, text=True, check=False)
    assert result.returncode != 0
    assert "Python 3.12" in result.stderr