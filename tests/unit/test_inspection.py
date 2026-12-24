"""Offline checks for the parser count inspection command."""

import json

import pytest

from dfoh.exceptions import PipelineError
from dfoh.ingestion.inspection import COUNT_KEYS, inspect_mrt


def test_inspect_reports_all_counts(config, fixtures):
    """Every documented count must be present in the inspection result."""
    result = inspect_mrt(fixtures / "mrt_records_sample.jsonl", "update", config)
    counts = result["counts"]
    assert set(COUNT_KEYS) <= set(counts)
    assert counts["records"] == 5
    assert counts["announcements"] == 4
    assert counts["withdrawals"] == 1
    assert counts["accepted_paths"] == 3
    assert counts["rejected_paths"] == 1
    assert counts["rejection_counts_by_reason"] == {"private_asn": 1}
    assert counts["observed_edges"] == 4
    # The flat keys stay available for backward-compatible scripted use.
    for key in COUNT_KEYS:
        assert result[key] == counts[key]


def test_inspect_rejects_invalid_arguments(config, fixtures):
    """Invalid record types and negative limits must fail clearly."""
    source = fixtures / "mrt_records_sample.jsonl"
    with pytest.raises(PipelineError, match="record_type"):
        inspect_mrt(source, "bogus", config)
    with pytest.raises(PipelineError, match="max_records"):
        inspect_mrt(source, "update", config, -1)


def test_inspect_requires_an_existing_local_file(config, tmp_path):
    """A missing local file must fail instead of downloading anything."""
    with pytest.raises(PipelineError, match="download it explicitly"):
        inspect_mrt(tmp_path / "absent.gz", "update", config)


def test_inspect_limit_is_reported_as_partial(config, fixtures):
    """A limited inspection must be flagged as partial."""
    result = inspect_mrt(fixtures / "mrt_records_sample.jsonl", "update", config, max_records=2)
    assert result["limited"] is True
    assert result["max_records"] == 2
    assert result["counts"]["records"] == 2


def test_inspect_cli_emits_json(config, fixtures, tmp_path, monkeypatch):
    """The CLI must print the counts as JSON."""
    from typer.testing import CliRunner

    from dfoh.cli import app

    runner = CliRunner()
    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        "parser:\n  backend: jsonl\nsources:\n  ripe_ris:\n    collector: rrc00\n",
        encoding="utf-8",
    )
    result = runner.invoke(
        app,
        [
            "inspect-mrt",
            str(fixtures / "mrt_records_sample.jsonl"),
            "--record-type",
            "update",
            "--config",
            str(config_path),
        ],
    )
    assert result.exit_code == 0, result.output
    payload = json.loads(result.stdout)
    assert payload["counts"]["records"] == 5
    assert payload["counts"]["observed_edges"] == 4


def test_inspect_cli_emits_text(config, fixtures, tmp_path):
    """The text output must list every count on its own line."""
    from typer.testing import CliRunner

    from dfoh.cli import app

    runner = CliRunner()
    config_path = tmp_path / "config.yaml"
    config_path.write_text(
        "parser:\n  backend: jsonl\nsources:\n  ripe_ris:\n    collector: rrc00\n",
        encoding="utf-8",
    )
    result = runner.invoke(
        app,
        [
            "inspect-mrt",
            str(fixtures / "mrt_records_sample.jsonl"),
            "--record-type",
            "update",
            "--config",
            str(config_path),
            "--output",
            "text",
        ],
    )
    assert result.exit_code == 0, result.output
    for label in (
        "records",
        "announcements",
        "withdrawals",
        "accepted_paths",
        "rejected_paths",
        "observed_edges",
    ):
        assert label in result.stdout
    assert "rejected[private_asn]" in result.stdout
