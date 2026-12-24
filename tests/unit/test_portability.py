"""Fresh-checkout paths and portable manifest recipes; no real data required."""

import json
from pathlib import Path

import pytest
import yaml
from typer.testing import CliRunner

from dfoh.catalog import build_catalog, load_specs, query_catalog
from dfoh.cli import app
from dfoh.config import Config, load_config
from dfoh.exceptions import PipelineError
from dfoh.ingestion.manifest import sha256_file, write_json
from dfoh.paths import manifest_reference
from dfoh.preprocessing.schemas import schema, write_rows


def test_config_root_outside_workspace(tmp_path, monkeypatch):
    workspace = tmp_path / "team workspace"
    (workspace / "configs").mkdir(parents=True)
    path = workspace / "configs/default.yaml"
    path.write_text(yaml.safe_dump(Config().model_dump(mode="json")))
    monkeypatch.chdir(tmp_path)
    cfg = load_config(Path("configs/default.yaml"), root=workspace)
    assert cfg.paths.raw == workspace / "data/raw"
    result = CliRunner().invoke(app, ["--root", str(workspace), "config", "validate"])
    assert result.exit_code == 0, result.output
    assert not (workspace / "data").exists()


def test_legacy_windows_provenance_relocation(tmp_path):
    target = tmp_path / "data/processed/rib/dataset_manifest.json"
    target.parent.mkdir(parents=True)
    target.write_text("{}")
    current = tmp_path / "data/processed/export/manifest.json"
    current.parent.mkdir(parents=True)
    old = r"Z:\old-user\repo\data\processed\rib\dataset_manifest.json"
    assert manifest_reference(old, current) == target
    with pytest.raises(PipelineError):
        manifest_reference(r"Z:\secrets\missing.json", current)


def test_recipe_arbitrary_paths_and_portable_catalog(tmp_path, monkeypatch):
    data = tmp_path / "data"
    path = data / "custom/team.parquet"
    write_rows(path, [{"value": 3}], schema("value:u32"))
    write_json(path.parent / "manifest.json", dict(status="COMPLETE", outputs={"team": dict(
        path=path.name, rows=1, size_bytes=path.stat().st_size, sha256=sha256_file(path))}))
    recipe = tmp_path / "catalog.json"
    recipe.write_text(json.dumps({"datasets": [dict(name="team", manifest="data/custom/manifest.json",
        path="data/custom/team.parquet", key="team", source_type="test")]}))
    monkeypatch.chdir(tmp_path.parent)
    catalog = data / "team.duckdb"
    assert build_catalog(catalog, tmp_path, load_specs(recipe))["views"] == {"team": 1}
    assert query_catalog(catalog, "SELECT * FROM team")["rows"] == [(3,)]