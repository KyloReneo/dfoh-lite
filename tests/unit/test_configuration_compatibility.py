"""One-field compatibility never migrates persisted metadata or relaxes integrity."""

import hashlib
import json
from copy import deepcopy

import pytest

from dfoh.config import Config, configuration_matches, legacy_configuration, metadata_matches
from dfoh.exceptions import PipelineError
from dfoh.ingestion.manifest import read_json, write_json
from dfoh.ingestion.mrt_parser import MRTParser
from dfoh.ingestion.resume import SourceBatches
from dfoh.ingestion.rib_compact import rib_compact


def test_exact_and_legacy_rules():
    current = Config().model_dump(mode="json")
    legacy = legacy_configuration(current)
    assert legacy is not None
    before = deepcopy(legacy)
    assert configuration_matches(current, current)
    assert configuration_matches(legacy, current)
    assert not configuration_matches(current, legacy)  # Migration is one-way.
    for days in (0, 2, 30):
        changed = deepcopy(current)
        changed["sources"]["ripe_ris"]["historical_update_days"] = days
        assert not configuration_matches(legacy, changed)
        assert configuration_matches(changed, changed)
        assert not configuration_matches(current, changed)
    changed = deepcopy(current)
    changed["filters"]["drop_loops"] = False
    assert not configuration_matches(legacy, changed)
    assert not metadata_matches({"config": legacy, "source": "old"}, {"config": current, "source": "new"})
    assert legacy == before


@pytest.mark.parametrize("damage", [None, "source", "schema", "config", "nondefault", "fingerprint"])
def test_legacy_ledger_hash_validation(config, tmp_path, damage):
    from dfoh.ingestion import resume
    source = tmp_path / "source.jsonl"
    source.write_text(json.dumps(dict(event_time="2024-04-15T00:00:00Z", message_type="announcement",
                                     prefix="192.0.2.0/24", as_path_raw="1 2")) + "\n")
    root = tmp_path / "ledgers"
    ledger = SourceBatches(root, source, "update", config, "jsonl")
    ledger.run(MRTParser(config.parser))
    state = read_json(ledger.path)
    state["config_schema_fingerprint"] = ledger.legacy_identity["config_schema_fingerprint"]
    write_json(ledger.path, state)
    original = ledger.path.read_bytes()
    if damage == "source":
        source.write_text(source.read_text() + "\n")
    elif damage == "schema":
        # A changed schema produces a different freshly recomputed legacy hash.
        from unittest.mock import patch
        with patch.object(resume, "MRT", resume.MRT.with_metadata({b"schema_version": b"changed"})):
            with pytest.raises(PipelineError, match="fingerprint"):
                SourceBatches(root, source, "update", config, "jsonl")
        return
    elif damage == "config":
        config.filters.drop_loops = False
    elif damage == "nondefault":
        config.sources.ripe_ris.historical_update_days = 0
    elif damage == "fingerprint":
        state["config_schema_fingerprint"] = hashlib.sha256(b"unrelated").hexdigest()
        write_json(ledger.path, state)
    if damage:
        with pytest.raises(PipelineError, match="fingerprint"):
            SourceBatches(root, source, "update", config, "jsonl")
    else:
        compatible = SourceBatches(root, source, "update", config, "jsonl")
        assert compatible.run(MRTParser(config.parser))["status"] == "COMPLETE"
        assert compatible.identity["config_schema_fingerprint"] == state["config_schema_fingerprint"]
        assert ledger.path.read_bytes() == original


def test_completed_compact_legacy_request_unchanged(config, tmp_path, monkeypatch):
    config.rib_compact.cleanup_parts_after_success = False
    source = tmp_path / "bview.jsonl"
    source.write_text(json.dumps(dict(event_time="2024-04-15T00:00:00Z", message_type="announcement",
                                     prefix="192.0.2.0/24", as_path_raw="1 2")) + "\n")
    rib_compact(source, config, 1)
    root = config.paths.interim / str(config.run.detection_date) / config.run.run_id / "rib_compact"
    marker = root / "completed.json"
    saved = read_json(marker)
    saved["request"]["config"] = legacy_configuration(saved["request"]["config"])
    saved["identity"]["mode_identity"]["original_config"] = legacy_configuration(
        saved["identity"]["mode_identity"]["original_config"])
    write_json(marker, saved)
    before = {p: p.read_bytes() for directory in (root, config.paths.processed)
              for p in directory.rglob("*") if p.is_file()}
    monkeypatch.setattr("dfoh.ingestion.rib_compact.MRTParser", lambda *_: pytest.fail("No parsing permitted"))
    assert rib_compact(source, config, 1)["status"] == "COMPLETE"
    assert all(p.read_bytes() == content for p, content in before.items())
    config.sources.ripe_ris.historical_update_days = 2
    with pytest.raises(PipelineError, match="fingerprint"):
        rib_compact(source, config, 1)