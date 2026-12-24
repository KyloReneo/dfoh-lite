"""Offline fixtures; accidental real HTTP requests fail immediately."""

import os
from pathlib import Path

import pytest
import requests

from dfoh.config import Config


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    def blocked(*args, **kwargs):
        raise AssertionError("Network access is forbidden in normal tests")

    monkeypatch.setattr(requests.sessions.Session, "request", blocked)


@pytest.fixture
def config(tmp_path):
    data = Config().model_dump(mode="json")
    data["paths"] = {name: str(tmp_path / name) for name in ("raw", "interim", "processed")}
    data["parser"].update(backend="jsonl", batch_rows=2)
    data["storage"]["parquet_row_group_size"] = 2
    return Config.model_validate(data)


@pytest.fixture
def fixtures():
    return Path(__file__).parent / "fixtures"


def _require_python_parser():
    """Return the installed parser module, or skip with an actionable message."""
    try:
        import pybgpkit_parser
    except ImportError:  # pragma: no cover - depends on the environment
        pytest.skip(
            "The real BGPKIT parser is not installed. Install it with "
            "'pip install -e \".[bgpkit]\"' (package name: pybgpkit-parser), "
            "then re-run with 'pytest -m real_mrt'."
        )
    return pybgpkit_parser


@pytest.fixture(scope="session")
def bgpkit_parser_module():
    """The installed pybgpkit_parser module, or an actionable skip."""
    return _require_python_parser()


@pytest.fixture(scope="session")
def real_mrt_file():
    """A real MRT file for decoder tests, or an actionable skip.

    The committed minimal fixture is used by default. Set ``DFOH_REAL_MRT_FILE``
    to point at a genuine RIPE RIS or RouteViews file instead.
    """
    override = os.environ.get("DFOH_REAL_MRT_FILE", "")
    if override:
        path = Path(override)
        if not path.is_file():
            pytest.skip(
                f"DFOH_REAL_MRT_FILE points at {path}, which is not a readable file. "
                "Point it at a local MRT file, or unset it to use the committed fixture."
            )
        return path
    path = Path(__file__).parent / "fixtures" / "mrt_minimal.mrt"
    if not path.is_file():
        pytest.skip(
            f"The committed MRT fixture {path} is missing. Regenerate it with "
            "'python tests/fixtures/make_mrt_fixture.py', or set DFOH_REAL_MRT_FILE "
            "to a local MRT file."
        )
    return path
