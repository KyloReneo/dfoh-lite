"""Candidate times need observation provenance, not topology membership."""

from datetime import timedelta

import pytest

from dfoh.exceptions import PipelineError
from dfoh.features.dataset import _candidates
from dfoh.ingestion.manifest import sha256_file, write_json
from dfoh.preprocessing.schemas import CANDIDATES, write_rows
from tests.integration.test_feature_extraction import candidate_row


@pytest.mark.parametrize("position,accepted", [
    ("start", True), ("end_minus", True), ("end", False),
    ("before", False), ("year_old", False),
])
def test_update_boundaries(config, tmp_path, position, accepted):
    ris = config.sources.ripe_ris
    stamp = {"start": ris.updates_start, "end_minus": ris.updates_end - timedelta(microseconds=1),
             "end": ris.updates_end, "before": ris.updates_start - timedelta(microseconds=1),
             "year_old": ris.updates_start - timedelta(days=365)}[position]
    row = candidate_row(config, 1, 3)
    row.update(first_seen=stamp, last_seen=stamp)
    path = tmp_path / "candidates.parquet"
    write_rows(path, [row], CANDIDATES)
    if accepted:
        assert len(_candidates(path, config)) == 1
    else:
        with pytest.raises(PipelineError, match="window"):
            _candidates(path, config)


@pytest.mark.parametrize("kind", ["rib", "historical_update"])
@pytest.mark.parametrize("damage", [None, "before_lower", "upper", "hash", "late_snapshot", "contradiction"])
def test_explicit_source_bounds(config, tmp_path, kind, damage):
    start = config.sources.ripe_ris.updates_start
    lower = start - timedelta(days=config.sources.ripe_ris.historical_update_days)
    row = candidate_row(config, 1, 3)
    row.update(first_seen=lower, last_seen=lower)
    if damage == "before_lower":
        row.update(first_seen=lower - timedelta(microseconds=1), last_seen=lower - timedelta(microseconds=1))
    elif damage == "upper":
        row.update(first_seen=start, last_seen=start)
    path = tmp_path / "candidates.parquet"
    write_rows(path, [row], CANDIDATES)
    source = dict(record_type=kind, source_sha256="a" * 64, window_start=lower.isoformat(),
                  window_end_exclusive=start.isoformat(), snapshot_time=start.isoformat())
    if damage == "late_snapshot":
        if kind == "rib":
            source["snapshot_time"] = (start + timedelta(seconds=1)).isoformat()
        else:
            source["window_end_exclusive"] = (start + timedelta(seconds=1)).isoformat()
    write_json(tmp_path / "candidate_time_provenance.json", dict(status="COMPLETE",
        source_run_id=config.run.run_id, candidate_sha256="bad" if damage == "hash" else sha256_file(path),
        sources=[source]))
    if damage == "contradiction":
        write_json(tmp_path / "known_topology.manifest.json", {"candidate_sha256": sha256_file(path)})
    # Upper source boundary equals update start and is independently valid as an Update.
    if damage in {None, "upper"}:
        assert len(_candidates(path, config)) == 1
    else:
        with pytest.raises(PipelineError):
            _candidates(path, config)