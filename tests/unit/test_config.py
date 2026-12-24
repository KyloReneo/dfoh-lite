from pathlib import Path

import pytest
from pydantic import ValidationError
from typer.testing import CliRunner

from dfoh.cli import app, configured
from dfoh.config import Config, load_config


def test_default():
    assert load_config(Path("configs/default.yaml")) == Config()
    assert CliRunner().invoke(app, ["config", "validate"]).exit_code == 0


@pytest.mark.parametrize(
    "section,key,value",
    [
        ("ris", "updates_end", "2024-04-14T00:00:00Z"),
        ("ris", "updates_start", "2024-04-14T00:00:00Z"),
        ("ris", "updates_start", "2024-04-15T00:00:00"),
        ("ris", "updates_start", "2024-04-15T00:01:00Z"),
        ("ris", "collector", "routeviews"),
        ("ris", "rib_file", "../escape.gz"),
        ("ris", "update_interval_minutes", 0),
        ("ris", "base_url", "http://example.org/"),
        ("ris", "rib_file", "bview.20240415.0800.gz"),
        ("ris", "rib_file", "bad.gz"),
        ("caida", "snapshot_date", "2024-05-01"),
        ("caida", "relationships_file", "..\\bad"),
        ("filters", "address_family", "ipv6"),
        ("run", "timezone", "Europe/London"),
    ],
)
def test_invalid(section, key, value):
    data = Config().model_dump(mode="json")
    target = (
        data["sources"]["ripe_ris" if section == "ris" else "caida"]
        if section in {"ris", "caida"}
        else data[section]
    )
    target[key] = value
    with pytest.raises(ValidationError):
        Config.model_validate(data)


def test_overrides():
    cfg = configured(Path("configs/default.yaml"), "2023-12-31", "rrc01", "cli", "DEBUG")
    assert str(cfg.sources.caida.snapshot_date) == "2023-12-01"
    assert cfg.sources.ripe_ris.rib_file == "bview.20231231.0000.gz"
    assert "/rrc01/" in cfg.sources.ripe_ris.base_url
    assert CliRunner().invoke(app, ["config", "validate", "--log-level", "nonsense"]).exit_code == 1


@pytest.mark.parametrize("path", sorted(Path("configs").glob("*.yaml")))
def test_all_shipped_configs(path):
    assert load_config(path).run.run_id


@pytest.mark.parametrize("content", ["parser:\n  batch_rows: 1\n  batch_rows: 2\n", "run: {}\nrun: {}\n"])
def test_duplicate_yaml_keys_rejected(tmp_path, content):
    path = tmp_path / "duplicate.yaml"
    path.write_text(content)
    with pytest.raises(ValueError, match="Duplicate YAML key"):
        load_config(path)


@pytest.mark.parametrize("content", ["[]", "false", "0", "''"])
def test_non_mapping_yaml_rejected(tmp_path, content):
    path = tmp_path / "invalid.yaml"
    path.write_text(content)
    with pytest.raises(ValidationError):
        load_config(path)


@pytest.mark.parametrize("days", [0, 1, 7, 30])
def test_historical_update_days(days):
    data = Config().model_dump(mode="json")
    data["sources"]["ripe_ris"]["historical_update_days"] = days
    assert Config.model_validate(data).sources.ripe_ris.historical_update_days == days


@pytest.mark.parametrize("days", [-1, 31, 1.5, True, "1"])
def test_invalid_historical_update_days(days):
    data = Config().model_dump(mode="json")
    data["sources"]["ripe_ris"]["historical_update_days"] = days
    with pytest.raises(ValidationError):
        Config.model_validate(data)


def test_historical_default_and_omitted_yaml():
    assert Config().sources.ripe_ris.historical_update_days == 1
    assert load_config(Path("configs/default.yaml")).sources.ripe_ris.historical_update_days == 1


@pytest.mark.parametrize("filename,valid", [
    ("bview.20240415.0000.gz", True),
    ("bview.20240414.1600.gz", True),
    ("bview.20240414.1555.gz", False),
    ("bview.20240415.0005.gz", False),
])
def test_rib_chronology_boundaries(filename, valid):
    data = Config().model_dump(mode="json")
    data["sources"]["ripe_ris"]["rib_file"] = filename
    if valid:
        Config.model_validate(data)
    else:
        with pytest.raises(ValidationError, match="RIB"):
            Config.model_validate(data)
