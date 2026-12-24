"""Two-pass candidates preserve canonical duplicate evidence and thresholds."""

from collections import Counter

import pyarrow.parquet as pq
import pytest

from dfoh.ingestion.manifest import read_json
from dfoh.preprocessing.candidate_two_pass import run_two_pass
from dfoh.preprocessing.schemas import iter_rows
from tests.unit.test_dfoh_export import prepare


def multiset(path):
    return Counter(str(sorted(r.items())) for r in iter_rows(path))


@pytest.mark.parametrize("minimum", [1, 3])
def test_two_pass_matches_canonical(config, tmp_path, minimum):
    config.candidate_detection.min_observations = minimum
    candidate_dir, routes, edges, _ = prepare(config, tmp_path)
    baseline = tmp_path / "baseline.parquet"
    rib = tmp_path / "compact/edges.parquet"
    out = tmp_path / "two-pass"
    plan = run_two_pass(baseline, rib, rib.parent / "dataset_manifest.json", edges, routes, out,
                        config, dry_run=True)
    assert not out.exists()
    assert plan["required_free_bytes"] < 9 * 1024**3
    result = run_two_pass(baseline, rib, rib.parent / "dataset_manifest.json", edges, routes, out, config)
    assert result["status"] == "COMPLETE"
    assert multiset(out / "candidate_paths") == multiset(candidate_dir / "candidate_paths.parquet")
    assert multiset(out / "new_link_candidates.parquet") == multiset(candidate_dir / "new_link_candidates.parquet")
    assert not (out / ".candidate-stage").exists()
    assert pq.read_table(out / "new_link_candidates.parquet").num_rows == (1 if minimum == 1 else 0)


def test_failed_export_retains_keys_and_resumes(config, tmp_path, monkeypatch):
    from dfoh.preprocessing import candidate_two_pass as module
    _, routes, edges, _ = prepare(config, tmp_path)
    out = tmp_path / "two-pass"
    original = module.atomic_writer

    def fail(path, *args, **kwargs):
        if path.name.startswith("evidence-"):
            raise OSError("synthetic interruption")
        return original(path, *args, **kwargs)

    monkeypatch.setattr(module, "atomic_writer", fail)
    args = (tmp_path / "baseline.parquet", tmp_path / "compact/edges.parquet",
            tmp_path / "compact/dataset_manifest.json", edges, routes, out, config)
    with pytest.raises(OSError):
        run_two_pass(*args)
    assert (out / ".candidate-stage/keys.parquet").exists()
    assert read_json(out / ".candidate-stage/checkpoint.json")["status"] == "FAILED"
    assert not (out / "candidate_manifest.json").exists()
    monkeypatch.setattr(module, "atomic_writer", original)
    assert run_two_pass(*args)["status"] == "COMPLETE"