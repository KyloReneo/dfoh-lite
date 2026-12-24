"""Explicit six-cached-update run; reuses 00:00 and never invokes RIB parsing."""

import argparse
import json
import shutil
import time
from pathlib import Path

import psutil

from dfoh.config import load_config
from dfoh.ingestion.downloader import existing_valid
from dfoh.ingestion.manifest import read_json, sha256_file, utc_now, write_json
from dfoh.ingestion.mrt_parser import MRTParser
from dfoh.ingestion.resume import parse_sources
from dfoh.monitoring import RunMonitor, heartbeat, observe
from dfoh.preprocessing.candidates import detect_candidates, require_disk
from dfoh.preprocessing.dfoh_export import export_new_edges
from dfoh.preprocessing.edges import build_edges
from dfoh.preprocessing.schemas import EDGES, ROUTES, iter_rows, validate_parquet, write_rows


def main() -> None:
    parser_args = argparse.ArgumentParser(description=__doc__)
    parser_args.add_argument("--config", type=Path, required=True)
    parser_args.add_argument("--output-directory", type=Path, required=True)
    parser_args.add_argument("--reuse-directory", type=Path, required=True)
    parser_args.add_argument("--baseline", type=Path, required=True)
    parser_args.add_argument("--rib-directory", type=Path, required=True)
    args = parser_args.parse_args()
    started = time.monotonic()
    cfg = load_config(args.config)
    root = cfg.paths.interim / str(cfg.run.detection_date)
    out = args.output_directory
    if out.exists():
        raise RuntimeError("Output already exists; refusing another candidate invocation")
    raw = cfg.paths.raw / "ripe-ris" / cfg.sources.ripe_ris.collector / str(cfg.run.detection_date)
    entries = read_json(raw / "manifest.json")["files"]
    from dfoh.ingestion.ripe_ris import generate_update_filenames
    ris = cfg.sources.ripe_ris
    sources = [raw / name for name in generate_update_filenames(ris.updates_start, ris.updates_end)]
    if len(sources) != 6:
        raise ValueError("This bounded experiment runner requires exactly six five-minute sources")
    for source in sources:
        if not existing_valid(source, entries[source.name], entries[source.name]["original_url"]):
            raise RuntimeError(f"Cached source verification failed: {source}")
    old = args.reuse_directory
    old_state = read_json(old / "stage_state.json")
    for name, expected in (("routes_clean", ROUTES), ("observed_edges", EDGES)):
        path = old / f"{name}.parquet"
        validate_parquet(path, expected)
        if not any(s.get("checksums", {}).get(name) == sha256_file(path) for s in old_state.values()):
            raise RuntimeError("Original 00:00 handoff checksum mismatch")
    require_disk(cfg.paths.raw)
    root.mkdir(parents=True, exist_ok=True)
    parsed = [{"source": str(sources[0].resolve()), "reused": True,
               "routes": old / "routes_clean.parquet", "edges": old / "observed_edges.parquet"}]
    with RunMonitor(root / cfg.run.run_id, cfg.run.run_id):
        with heartbeat("six_updates", []):
            parser = MRTParser(cfg.parser)
            for source in sources[1:]:
                require_disk(root)
                directory = root / source.name
                outputs = {"routes_clean": directory / "routes_clean",
                           "rejected_paths": directory / "rejected_paths"}
                observe("stage_transition", stage="normalize_update", source_file=source.name)
                parse_sources([(source, "update")], cfg, parser, directory / "source_batches", outputs)
                observe("stage_transition", stage="update_edges", source_file=source.name)
                edges = directory / "observed_edges"
                build_edges(outputs["routes_clean"], edges, cfg.parser.batch_rows)
                parsed.append({"source": str(source.resolve()), "reused": False,
                               "routes": outputs["routes_clean"], "edges": edges})
            combined = root / "combined"
            for name, key, expected in (("routes_clean", "routes", ROUTES), ("observed_edges", "edges", EDGES)):
                require_disk(root)
                observe("stage_transition", stage="combine_" + name)
                rows = (row for entry in parsed for row in iter_rows(entry[key], cfg.parser.batch_rows))
                write_rows(combined / name, rows, expected, cfg.parser.batch_rows)
            checkpoint = combined / "stage_state.json"
            write_json(checkpoint, {"combined_updates": {"status": "COMPLETE", "checksums": {
                name: sha256_file(combined / name) for name in ("routes_clean", "observed_edges")},
                "sources": [{"path": str(s.resolve()), "sha256": sha256_file(s)} for s in sources]}})
            baseline = args.baseline
            rib = args.rib_directory
            observe("stage_transition", stage="candidates_with_rib")
            result = detect_candidates(baseline, combined / "observed_edges", combined / "routes_clean",
                out / "new_link_candidates.parquet", out / "candidate_paths.parquet", cfg,
                rib_edges=rib / "edges.parquet", rib_manifest=rib / "dataset_manifest.json",
                topology=out / "known_topology.parquet")
            observe("stage_transition", stage="dfoh_export")
            export = export_new_edges(out, combined / "routes_clean", combined / "observed_edges", checkpoint,
                                      out / "dfoh-export-v1", expected_candidates=None,
                                      expected_evidence=None, recurrence_30m=True)
            summary = {"status": "COMPLETE", "completed_at": utc_now(),
                       "coverage": {"expected": 6, "present_verified": 6, "processed_new": 5, "reused": 1},
                       "sources": [dict(source=p["source"], reused=p["reused"]) for p in parsed],
                       "candidates": result, "export": export,
                       "elapsed_seconds": time.monotonic() - started,
                       "peak_rss_bytes": getattr(psutil.Process().memory_info(), "peak_wset", None),
                       "peak_spill_bytes": "NOT RECORDED", "final_free_disk_bytes": shutil.disk_usage(out).free}
            write_json(out / "run_summary.json", summary)
            print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()