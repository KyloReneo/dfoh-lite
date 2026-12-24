import pyarrow.parquet as pq
import pytest

from dfoh.exceptions import PipelineError
from dfoh.ingestion.pipeline import Pipeline
from dfoh.preprocessing.candidates import candidate_connection, parquet_input


@pytest.mark.parametrize(
    "changes,expected,observations",
    [
        ({}, 1, 2),
        ({"min_observations": 3}, 0, None),
        ({"min_unique_paths": 3}, 0, None),
        ({"min_unique_peers": 3}, 0, None),
        ({"origin_adjacent_only": True}, 1, 1),
    ],
)
def test_filters(config, fixtures, changes, expected, observations):
    data = config.model_dump(mode="json")
    data["candidate_detection"].update(changes)
    cfg = type(config).model_validate(data)
    pipeline = Pipeline(cfg)
    pipeline.run(
        fixture_caida=fixtures / "caida_as_rel_sample.txt",
        fixture_mrt=[(fixtures / "mrt_records_sample.jsonl", "update")],
    )
    rows = pq.read_table(pipeline.outputs["new_link_candidates"]).to_pylist()
    assert len(rows) == expected
    if rows:
        assert rows[0]["observation_count"] == observations
        assert (rows[0]["asn_low"], rows[0]["asn_high"]) == (2, 3)
        if changes.get("origin_adjacent_only"):
            assert not rows[0]["is_bidirectional"]


def test_low_disk_preflight(tmp_path, monkeypatch):
    from collections import namedtuple

    usage = namedtuple("usage", "total used free")
    monkeypatch.setattr("dfoh.preprocessing.candidates.shutil.disk_usage", lambda _: usage(100, 99, 1))
    with pytest.raises(PipelineError, match="8 GiB"):
        with candidate_connection(tmp_path, []):
            pytest.fail("Low-disk preflight opened DuckDB")
    assert not list(tmp_path.glob(".duckdb-spill-*"))


def test_manifest_only_and_cleanup(config, fixtures):
    pipeline = Pipeline(config)
    pipeline.run(fixture_caida=fixtures / "caida_as_rel_sample.txt",
                 fixture_mrt=[(fixtures / "mrt_records_sample.jsonl", "update")])
    observed = pipeline.outputs["observed_edges"]
    (observed / "unlisted.parquet").write_bytes(b"must not read")
    assert "unlisted" not in parquet_input(observed)
    inputs = [pipeline.outputs[key] for key in ("baseline_edges", "observed_edges", "routes_clean")]
    with pytest.raises(RuntimeError, match="controlled"):
        with candidate_connection(pipeline.processed, inputs) as connection:
            assert connection.execute("SELECT current_setting('threads')").fetchone()[0] == 1
            assert connection.execute("SELECT current_setting('memory_limit')").fetchone()[0] == "488.2 MiB"
            assert connection.execute("SELECT current_setting('max_temp_directory_size')").fetchone()[0] == "3.7 GiB"
            assert list(pipeline.processed.glob(".duckdb-spill-*"))
            raise RuntimeError("controlled")
    assert not list(pipeline.processed.glob(".duckdb-spill-*"))
    pipeline.candidates()
    assert pipeline.benchmarks["candidates"]["mode"] == "reuse"
    (observed / "_dataset.json").unlink()
    with pytest.raises(PipelineError, match="Unpublished"):
        parquet_input(observed)
