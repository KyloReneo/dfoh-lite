"""Offline adapter tests: the backend boundary is mocked, nothing is decoded."""

import io
import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from dfoh.config import ParserConfig
from dfoh.exceptions import ParserUnavailable, PipelineError
from dfoh.ingestion.mrt_parser import MRTParser, normalize_bgpkit


@pytest.mark.parametrize("skip", [-1, 1000])
def test_invalid_resume_offset_rejected(config, fixtures, skip):
    with pytest.raises(PipelineError, match="skip|offset"):
        list(MRTParser(config.parser).records(fixtures / "mrt_records_sample.jsonl", "rrc00", "rib", skip=skip))

ITEM = dict(
    timestamp=1713139203,
    elem_type="A",
    peer_asn=1,
    peer_ip="192.0.2.1",
    prefix="203.0.113.0/24",
    as_path="1 2 3",
    next_hop="192.0.2.2",
)


def test_python_adapter(monkeypatch, tmp_path):
    elem = SimpleNamespace(to_dict=lambda: ITEM)
    module = SimpleNamespace(Parser=lambda **kwargs: iter([elem]))
    monkeypatch.setattr("dfoh.ingestion.mrt_parser.importlib.import_module", lambda name: module)
    parser = MRTParser(ParserConfig())
    assert parser.backend == "python"
    records = list(parser.records(tmp_path / "rib.gz", "rrc00", "rib"))
    assert records[0].as_path_raw == "1 2 3"
    assert records[0].record_type == "rib"
    assert (
        normalize_bgpkit(
            ITEM | {"elem_type": "W"}, tmp_path / "update.gz", "rrc00", "update"
        ).message_type
        == "withdrawal"
    )
    with pytest.raises(PipelineError):
        normalize_bgpkit(ITEM | {"elem_type": "unknown"}, tmp_path / "update.gz", "rrc00", "update")
    with pytest.raises(PipelineError):
        normalize_bgpkit(ITEM, tmp_path / "update.gz", "rrc00", "bad")


def test_missing_backend(monkeypatch):
    def missing(name):
        raise ImportError("fixture")

    monkeypatch.setattr("dfoh.ingestion.mrt_parser.shutil.which", lambda name: None)
    monkeypatch.setattr("dfoh.ingestion.mrt_parser.importlib.import_module", missing)
    with pytest.raises(ParserUnavailable, match="pip install"):
        MRTParser(ParserConfig(backend="python"))
    with pytest.raises(ParserUnavailable, match="executable=.*missing"):
        MRTParser(ParserConfig())


@pytest.mark.parametrize("exit_code", [0, 2])
def test_cli_adapter(monkeypatch, tmp_path, exit_code):
    monkeypatch.setattr("dfoh.ingestion.mrt_parser.shutil.which", lambda name: "parser.exe")
    process = Mock(stdout=io.StringIO(json.dumps(ITEM) + "\n"), returncode=exit_code)
    process.wait.return_value = exit_code
    process.poll.return_value = exit_code
    popen = Mock(return_value=process)
    monkeypatch.setattr("dfoh.ingestion.mrt_parser.subprocess.Popen", popen)
    parser = MRTParser(ParserConfig(backend="cli"))
    if exit_code:
        with pytest.raises(PipelineError, match="exit=2"):
            list(parser.records(tmp_path / "update.gz", "rrc00", "update"))
    else:
        assert len(list(parser.records(tmp_path / "update.gz", "rrc00", "update"))) == 1
    assert popen.call_args.args[0][1] == "--json"


def test_cli_dialect_is_normalized(tmp_path):
    """The Rust CLI dialect must normalize to the same record as the Python one.

    Upstream serde renames the element type to ``type`` with lowercase values
    and serializes the AS path as a JSON array, unlike the Python binding.
    """
    cli_element = {
        "timestamp": 1713139203,
        "type": "announce",
        "peer_ip": "192.0.2.1",
        "peer_asn": 1,
        "prefix": "203.0.113.0/24",
        "as_path": [1, 2, 3],
        "next_hop": "192.0.2.2",
    }
    record = normalize_bgpkit(cli_element, tmp_path / "update.gz", "rrc00", "update")
    assert record.message_type == "announcement"
    assert record.as_path_raw == "1 2 3"
    assert record.prefix == "203.0.113.0/24"


def test_cli_withdrawal_dialect_is_normalized(tmp_path):
    """The CLI withdrawal dialect must normalize to a withdrawal."""
    cli_element = {
        "timestamp": 1713139203,
        "type": "withdraw",
        "peer_ip": "192.0.2.1",
        "peer_asn": 1,
        "prefix": "203.0.113.0/24",
        "as_path": None,
        "next_hop": None,
    }
    record = normalize_bgpkit(cli_element, tmp_path / "update.gz", "rrc00", "update")
    assert record.message_type == "withdrawal"
    assert record.as_path_raw is None


def test_cli_as_set_dialect_is_normalized(tmp_path):
    """An AS set in the CLI array form must keep its explicit marker."""
    cli_element = {
        "timestamp": 1713139203,
        "type": "announce",
        "peer_ip": "192.0.2.1",
        "peer_asn": 1,
        "prefix": "203.0.113.0/24",
        "as_path": [[64512, 64513]],
        "next_hop": "192.0.2.2",
    }
    record = normalize_bgpkit(cli_element, tmp_path / "update.gz", "rrc00", "update")
    assert record.as_path_raw == "{64512,64513}"


def test_cli_verbose_segment_dialect_is_normalized(tmp_path):
    """A verbose AS path segment object must normalize to the plain text form."""
    cli_element = {
        "timestamp": 1713139203,
        "type": "announce",
        "peer_ip": "192.0.2.1",
        "peer_asn": 1,
        "prefix": "203.0.113.0/24",
        "as_path": [{"ty": "AS_SEQUENCE", "values": [1, 2, 3]}],
        "next_hop": "192.0.2.2",
    }
    record = normalize_bgpkit(cli_element, tmp_path / "update.gz", "rrc00", "update")
    assert record.as_path_raw == "1 2 3"


def test_confederation_segment_is_preserved_for_rejection(tmp_path):
    """Confederation segments must keep a marker the policy rejects."""
    cli_element = {
        "timestamp": 1713139203,
        "type": "announce",
        "peer_ip": "192.0.2.1",
        "peer_asn": 1,
        "prefix": "203.0.113.0/24",
        "as_path": [{"ty": "AS_CONFED_SEQUENCE", "values": [65001]}],
        "next_hop": "192.0.2.2",
    }
    record = normalize_bgpkit(cli_element, tmp_path / "update.gz", "rrc00", "update")
    assert record.as_path_raw is not None
    assert "(" in record.as_path_raw


def test_unsupported_element_type_fails_clearly(tmp_path):
    """An unknown element type must raise a clear pipeline error."""
    with pytest.raises(PipelineError, match="elem_type"):
        normalize_bgpkit(
            {"timestamp": 0, "elem_type": "Z", "prefix": "203.0.113.0/24"},
            tmp_path / "update.gz",
            "rrc00",
            "update",
        )


def test_unsupported_as_path_is_rejected(tmp_path):
    """An AS path that cannot be rendered must fail instead of being dropped."""
    with pytest.raises(PipelineError, match="as_path"):
        normalize_bgpkit(
            {"timestamp": 0, "elem_type": "A", "prefix": "203.0.113.0/24", "as_path": 5},
            tmp_path / "update.gz",
            "rrc00",
            "update",
        )
