"""Download dated public archives and export one row per new link and path."""

import argparse
import csv
import shutil
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory

from dfoh.config import Config
from dfoh.exceptions import PipelineError
from dfoh.exports.full import DETAILS, FEATURES, KEYS, export_ml_full
from dfoh.ingestion.manifest import publication_lock, read_json, sha256_file, write_json

from .observations import baseline, handoff, observe
from .rib import extract
from .sources import CAIDA, ONE_DAY, Cache, gather
from .training import build_models

OUTPUTS = {
    "X_27.csv": FEATURES,
    "ml_features_27.csv": DETAILS,
    "checked_paths_27.csv": (*KEYS, *FEATURES),
}
VERSION = "auto27-v1"


def timestamp(value):
    t = datetime.fromisoformat(value)
    if t.tzinfo is None:
        t = t.replace(tzinfo=UTC)
    t = t.astimezone(UTC)
    if t.minute % 5 or t.second or t.microsecond:
        raise ValueError("Use timestamps aligned to five minutes")
    return t


def windows(start, end):
    if start >= end:
        raise ValueError("End must be after start")
    while start < end:
        stop = min(end, start.replace(hour=0, minute=0) + ONE_DAY)
        yield start, stop
        start = stop


def configuration(start, end, files):
    rel = files["relations"].name
    return Config.model_validate(
        dict(
            run=dict(
                run_id=f"rrc00-{start:%Y%m%d-%H%M}-{end:%Y%m%d-%H%M}", detection_date=start.date()
            ),
            sources=dict(
                ripe_ris=dict(
                    month=f"{start:%Y.%m}",
                    rib_file=files["rib"].name,
                    updates_start=start,
                    updates_end=end,
                    historical_update_days=0,
                ),
                caida=dict(
                    base_url=CAIDA + "as-relationships/serial-1/",
                    snapshot_date=datetime.strptime(rel[:8], "%Y%m%d").date(),
                    relationships_file=rel,
                ),
            ),
        )
    )


def write_headers(folder):
    folder.mkdir()
    for name, columns in OUTPUTS.items():
        with (folder / name).open("x", encoding="ascii", newline="") as f:
            csv.writer(f, lineterminator="\n").writerow(columns)


def daily(root, work, start, end):
    print("RRC00", start.isoformat(), "to", end.isoformat(), flush=True)
    raw = root / "raw"
    files = gather(Cache(raw), start, end)
    sources = {
        k: dict(name=p.name, **read_json(raw / (p.name + ".source.json"))) for k, p in files.items()
    }
    config = configuration(start, end, files)
    print("Constructing baseline and replaying announcements...", flush=True)
    edges = baseline(files["relations"], extract(files["rib"], root / "cache"))
    candidates = observe(files, edges, config)
    out = work / "export"
    print(len(candidates), "new links compared with", len(edges), "baseline edges", flush=True)
    if not candidates:
        write_headers(out)
        return dict(
            configuration=config.model_dump(mode="json"),
            sources=sources,
            counts=dict(links=0, paths=0, checked_paths=0),
        )
    graph = handoff(work, edges, candidates, config)
    print("Fitting three path models from historical observations and simulations...", flush=True)
    previous = extract(files["previous"], root / "cache")
    build_models(work, previous, files, graph, edges, candidates, start)
    del edges, candidates, graph
    print("Scoring paths and joining peering and direction evidence...", flush=True)
    info = export_ml_full(
        work / "links.csv",
        work / "paths.csv",
        work / "graph.tsv",
        files["pdb"],
        files["org"],
        files["radb"],
        files["cones"],
        work / "models",
        out,
        config,
    )
    info.update(sources=sources, training=read_json(work / "models" / "info.json"))
    return info


def run(root, start, end):
    folder = root / f"{start:%Y%m%dT%H%MZ}_{end:%Y%m%dT%H%MZ}"
    root.mkdir(exist_ok=True, parents=True)
    with publication_lock(root / ".run.lock"):
        if folder.exists():
            info = read_json(folder / "manifest.json")
            if (
                info.get("version") != VERSION
                or info.get("start") != start.isoformat()
                or info.get("end_exclusive") != end.isoformat()
                or info.get("columns") != list(FEATURES)
                or info.get("outputs") != {k: sha256_file(folder / k) for k in OUTPUTS}
            ):
                raise ValueError("Existing output changed or incompatible. Use another --root")
            print("Verified existing results")
            return folder
        with TemporaryDirectory(dir=root) as tmp:
            stage = Path(tmp) / "result"
            write_headers(stage)
            days = []
            for a, b in windows(start, end):
                with TemporaryDirectory(dir=tmp) as wd:
                    work = Path(wd)
                    info = daily(root, work, a, b)
                    print(info["counts"], flush=True)
                    days.append(info)
                    for name, columns in OUTPUTS.items():
                        with (
                            (work / "export" / name).open("rb") as source,
                            (stage / name).open("ab") as output,
                        ):
                            if source.readline().rstrip() != ",".join(columns).encode("ascii"):
                                raise ValueError(f"Unexpected columns in {name}")
                            shutil.copyfileobj(source, output)
            write_json(
                stage / "manifest.json",
                dict(
                    version=VERSION,
                    start=start.isoformat(),
                    end_exclusive=end.isoformat(),
                    columns=list(FEATURES),
                    windows=days,
                    outputs={name: sha256_file(stage / name) for name in OUTPUTS},
                ),
            )
            stage.rename(folder)
    return folder


def main():
    parser = argparse.ArgumentParser(prog="python run27.py", description=__doc__)
    parser.add_argument(
        "start", help="ISO start (UTC by default), inclusive, on a 5-minute boundary"
    )
    parser.add_argument("end", help="ISO end, exclusive, on a 5-minute boundary")
    parser.add_argument("--root", type=Path, default=Path("data/auto27"))
    args = parser.parse_args()
    try:
        start, end = timestamp(args.start), timestamp(args.end)
        if end > datetime.now(UTC):
            raise ValueError("Use a completed historical interval")
        folder = run(args.root.resolve(), start, end)
    except (ValueError, OSError, RuntimeError, PipelineError) as exc:
        parser.exit(1, f"auto27: {exc}\n")
    print("CSV:", folder / "X_27.csv")


if __name__ == "__main__":
    main()
