"""Package derived numeric data and safe tree arrays, keeping AS paths private."""

import argparse
import gzip
import json
import shutil
from pathlib import Path
from tempfile import TemporaryDirectory

from dfoh.ingestion.manifest import sha256_file

from .score import predict
from .train import evaluate, load_data


def package(work, out):
    if out.exists():
        raise FileExistsError(out)
    data = work / "dataset"
    models = work / "model"
    summary = json.loads((data / "dataset.json").read_text())
    metrics = json.loads((models / "metrics.json").read_text())
    if metrics["dataset_sha256"] != sha256_file(data / "dataset.json") or metrics[
        "model_sha256"
    ] != sha256_file(models / "main_rf.npz"):
        raise ValueError("Model or data manifest changed")
    out.parent.mkdir(exist_ok=True, parents=True)
    with TemporaryDirectory(dir=out.parent) as tmp:
        stage = Path(tmp) / "artifacts"
        stage.mkdir()
        for split in ("train", "test"):
            source = data / f"{split}_27.csv"
            with (
                source.open("rb") as f,
                gzip.GzipFile(
                    filename=stage / (source.name + ".gz"), mode="wb", mtime=0, compresslevel=6
                ) as z,
            ):
                shutil.copyfileobj(f, z)
            x, y = load_data(stage, split, summary)
        for file in (
            "cv.csv",
            "importance.csv",
            "test_predictions.csv",
            "main_rf.npz",
            "audit.json",
        ):
            shutil.copyfile(models / file, stage / file)
        shutil.copyfile(work / "clusters.csv", stage / "clusters.csv")
        if evaluate(y, predict(stage / "main_rf.npz", x)) != metrics["metrics"]:
            raise ValueError("Packaged predictions differ")
        (stage / "dataset.json").write_text(
            json.dumps(summary, indent=2), encoding="utf-8", newline="\n"
        )
        metrics["dataset_sha256"] = sha256_file(stage / "dataset.json")
        (stage / "metrics.json").write_text(
            json.dumps(metrics, indent=2), encoding="utf-8", newline="\n"
        )
        stage.rename(out)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    package(args.work, args.out)
