import bz2
import gzip

import pyarrow.parquet as pq
import pytest

from dfoh.exceptions import DownloadError, PipelineError
from dfoh.ingestion.downloader import Downloader
from dfoh.ingestion.manifest import read_json, sha256_file, utc_now, write_json
from dfoh.ingestion.pipeline import Pipeline
from dfoh.preprocessing.schemas import dataset_files


@pytest.mark.parametrize("persist", [True, False])
def test_optional_mrt_persistence(config, fixtures, tmp_path, persist, monkeypatch):
    data = config.model_dump(mode="json")
    data["parser"]["persist_mrt_records"] = persist
    cfg = type(config).model_validate(data)
    source = tmp_path / "records.jsonl"
    source.write_bytes((fixtures / "mrt_records_sample.jsonl").read_bytes())
    pipeline = Pipeline(cfg)
    pipeline.run(fixture_caida=fixtures / "caida_as_rel_sample.txt", fixture_mrt=[(source, "update")])
    assert (pipeline.interim / "mrt_records.parquet").exists() == persist
    rows = pq.read_table(pipeline.outputs["routes_clean"]).to_pylist()
    assert len(rows) == 4
    assert pq.read_table(pipeline.outputs["rejected_paths"]).num_rows == 1
    manifest = read_json(pipeline.manifest_path)
    if not persist:
        lineage = manifest["intermediate_lineage"]["mrt_records"]
        assert lineage["persisted"] is False
        assert lineage["source_checksums"] == {str(source): sha256_file(source)}
        assert "mrt_records" not in pipeline.outputs
    hashes = {name: sha256_file(path) for name, path in pipeline.outputs.items()}
    fresh = Pipeline(cfg)
    fresh.parse_ris([(source, "update")])
    fresh.routes()
    assert all(b["mode"] == "reuse" for b in fresh.benchmarks.values())
    assert hashes == {name: sha256_file(path) for name, path in fresh.outputs.items()}
    # Corruption must not be reused; source changes must also invalidate lineage.
    dataset_files(fresh.outputs["routes_clean"])[0].write_bytes(b"broken")
    fresh.routes()
    assert pq.read_table(fresh.outputs["routes_clean"]).to_pylist() == rows
    source.write_bytes(source.read_bytes() + source.read_bytes().splitlines(keepends=True)[0])
    with pytest.raises(PipelineError, match="Resume fingerprint changed"):
        fresh.parse_ris([(source, "update")])
    assert pq.read_table(fresh.outputs["routes_clean"]).to_pylist() == rows


def populate(pipeline, fixtures):
    entries = {}
    for item in pipeline.inventory():
        path = item["path"]
        data = (
            (fixtures / "caida_as_rel_sample.txt").read_bytes()
            if item["kind"] == "caida"
            else b"MRT fixture placeholder for mocked adapter"
        )
        path.write_bytes(bz2.compress(data) if item["kind"] == "caida" else gzip.compress(data))
        entry = dict(
            original_url=item["url"],
            local_path=path.name,
            byte_size=path.stat().st_size,
            sha256=sha256_file(path),
            download_timestamp=utc_now(),
            http_status=200,
        )
        entries.setdefault(path.parent, {})[path.name] = entry
    for directory, files in entries.items():
        write_json(directory / "manifest.json", {"files": files})


def test_inventory_and_raw_validation(config, fixtures):
    pipeline = Pipeline(config)
    assert len(pipeline.inventory()) == 290
    with pytest.raises(PipelineError, match="Missing/unverified"):
        pipeline.validate_raw()
    with pytest.raises(PipelineError, match="Unverified CAIDA"):
        pipeline.parse_caida()
    data = config.model_dump(mode="json")
    data["sources"]["ripe_ris"]["updates_end"] = "2024-04-15T00:10:00Z"
    pipeline = Pipeline(type(config).model_validate(data))
    populate(pipeline, fixtures)
    pipeline.validate_raw()
    assert pipeline.coverage["coverage_percentage"] == 100
    pipeline.parse_caida()
    update = pipeline.ris_dir / "updates.20240415.0005.gz"
    update.unlink()
    with pytest.raises(PipelineError, match="Incomplete"):
        pipeline.validate_raw()
    data["sources"]["ripe_ris"]["allow_incomplete_coverage"] = True
    partial = Pipeline(type(config).model_validate(data))
    partial.validate_raw()
    assert partial.coverage["coverage_percentage"] == 50

    class FixtureAdapter:
        backend = "mock"

        def __init__(self, cfg):
            pass

        def records(self, path, collector, kind):
            from dfoh.ingestion.mrt_parser import MRTParser

            yield from MRTParser(config.parser).records(
                fixtures / "mrt_records_sample.jsonl", collector, kind
            )

    # Only the external binary boundary is mocked; raw verification stays real.
    from unittest.mock import patch

    with patch("dfoh.ingestion.pipeline.MRTParser", FixtureAdapter):
        partial.parse_ris()
    assert partial.outputs["mrt_records"].exists()


def test_download_selection(config, monkeypatch):
    data = config.model_dump(mode="json")
    data["sources"]["ripe_ris"]["updates_end"] = "2024-04-15T00:05:00Z"
    pipeline = Pipeline(type(config).model_validate(data))
    calls = []
    monkeypatch.setattr(
        Downloader, "download", lambda self, url, path, force: calls.append(path.name)
    )
    pipeline.download("caida")
    assert calls == [config.sources.caida.relationships_file]
    calls.clear()
    pipeline.download("ris")
    assert calls == [config.sources.ripe_ris.rib_file, "updates.20240415.0000.gz"]

    def failed(self, url, path, force):
        if path.name.startswith("update"):
            raise DownloadError("fixture failure")

    monkeypatch.setattr(Downloader, "download", failed)
    with pytest.raises(DownloadError):
        pipeline.download("ris")
    data["sources"]["ripe_ris"]["allow_incomplete_coverage"] = True
    Pipeline(type(config).model_validate(data)).download("ris")


def test_production_orchestration_offline(config, fixtures, monkeypatch):
    data = config.model_dump(mode="json")
    data["parser"]["backend"] = "cli"
    data["sources"]["ripe_ris"]["updates_end"] = "2024-04-15T00:05:00Z"
    cfg = type(config).model_validate(data)
    pipeline = Pipeline(cfg)
    populate(pipeline, fixtures)
    original_fixture_config = config.parser

    class Adapter:
        backend = "cli"

        def __init__(self, cfg):
            pass

        def records(self, path, collector, kind):
            from dfoh.ingestion.mrt_parser import MRTParser

            yield from MRTParser(original_fixture_config).records(
                fixtures / "mrt_records_sample.jsonl", collector, kind
            )

    monkeypatch.setattr("dfoh.ingestion.pipeline.MRTParser", Adapter)
    # Every network boundary is stubbed; real compressed provenance files were prepared above.
    monkeypatch.setattr(Downloader, "download", lambda *args: None)
    report = pipeline.run()
    assert report["status"] == "success"
    assert report["coverage_percentage"] == 100
    assert report["rib_records"] == 5 and report["update_records"] == 5
    assert read_json(pipeline.interim / "source_inventory.json")["sources"]


def test_incomplete_fixture_parameters(config, fixtures):
    pipeline = Pipeline(config)
    with pytest.raises(PipelineError, match="requires both"):
        pipeline.run(fixture_caida=fixtures / "caida_as_rel_sample.txt")
    assert read_json(pipeline.report_path)["status"] == "failed"


def test_caida_conflict_revokes_lineage_without_removing_valid_outputs(config, fixtures, tmp_path):
    source = tmp_path / "relationships.txt"
    source.write_text("1|2|-1\n", encoding="utf-8")
    pipeline = Pipeline(config)
    pipeline.run(
        fixture_caida=source,
        fixture_mrt=[(fixtures / "mrt_records_sample.jsonl", "update")],
    )
    original = {name: sha256_file(path) for name, path in pipeline.outputs.items()}
    original_manifest = pipeline.manifest_path.read_bytes()
    stale_instance = Pipeline(config)
    source.write_text("1|2|-1\n2|1|-1\n", encoding="utf-8")

    with pytest.raises(PipelineError, match="Conflicting CAIDA"):
        pipeline.parse_caida(source)
    state = read_json(pipeline.state_path)
    assert state["parse_caida"]["status"] == "pending"
    assert state["parse_caida"]["signature"]["parents"] == {str(source): sha256_file(source)}
    assert "checksums" not in state["parse_caida"]
    assert "candidates" not in state
    assert original == {name: sha256_file(path) for name, path in pipeline.outputs.items()}

    for instance in (pipeline, stale_instance, Pipeline(config)):
        with pytest.raises(PipelineError, match="CAIDA parsing incomplete"):
            instance.candidates()
        with pytest.raises(PipelineError, match="CAIDA parsing incomplete"):
            instance.finish(utc_now())
    assert pipeline.manifest_path.read_bytes() == original_manifest
    with pytest.raises(PipelineError, match="Conflicting CAIDA"):
        Pipeline(config).parse_caida(source)

    # Restoring the valid inputs must re-parse, not reuse pending lineage.
    source.write_text("1|2|-1\n", encoding="utf-8")
    recovered = Pipeline(config)
    recovered.parse_caida(source)
    assert recovered.benchmarks["parse_caida"]["mode"] == "recompute"
    recovered.candidates()
    assert recovered.finish(utc_now())["status"] == "success"




def test_parse_updates_uses_verified_store_without_rib_or_caida(config, fixtures, monkeypatch):
    from dfoh.ingestion.mrt_parser import MRTParser

    data = config.model_dump(mode="json")
    data["sources"]["ripe_ris"]["updates_end"] = "2024-04-15T00:05:00Z"
    pipeline = Pipeline(type(config).model_validate(data))
    with pytest.raises(PipelineError, match="download update first"):
        pipeline.parse_updates()
    populate(pipeline, fixtures)
    for item in pipeline.inventory():
        if item["kind"] != "update":
            item["path"].unlink()
    original_records = MRTParser.records

    def records(self, path, collector, kind):
        yield from original_records(
            self, fixtures / "mrt_records_sample.jsonl", collector, kind
        )

    monkeypatch.setattr(MRTParser, "records", records)
    pipeline.parse_updates()
    assert pipeline.metrics["parsed_mrt_records"] == 5
    pipeline.parse_updates()
    assert pipeline.benchmarks["parse_ris_jsonl"]["mode"] == "reuse"
    source = next(item["path"] for item in pipeline.inventory() if item["kind"] == "update")
    source.write_bytes(b"corrupt")
    with pytest.raises(PipelineError, match="download update first"):
        pipeline.parse_updates()
