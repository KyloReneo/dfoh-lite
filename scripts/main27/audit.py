"""Audit link isolation, real path witnesses and held-out predictions before release."""

import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd

from dfoh.ingestion.manifest import sha256_file

from .sample import edges, pair, records
from .score import predict
from .train import evaluate, load_data


def audit(args):
    folder = args.work / "dataset"
    models = args.work / "model"
    summary = json.loads((folder / "dataset.json").read_text())
    for name in ("graph", "previous", "irr", "rib", "aux_train", "aux_test", "candidates"):
        if sha256_file(getattr(args, name)) != summary["inputs"][name]["sha256"]:
            raise ValueError(f"{name} checksum mismatch")
    graph = edges(args.graph)
    extra = edges(args.previous) | edges(args.irr)
    reserved = set()
    forbidden = set()
    for file in (args.aux_train, args.aux_test, args.candidates):
        for row in records(file):
            reserved.add(pair(int(row["asn_low"]), int(row["asn_high"])))
            forbidden.update(row[k] for k in ("as_path", "base_as_path") if k in row)
    seen = set()
    bases = set()
    paths = set()
    splits = {}
    for split in ("train", "test"):
        data, y = load_data(folder, split, summary)
        keys_path = folder / f"{split}_keys.csv"
        if sha256_file(keys_path) != summary["splits"][split]["keys_sha256"]:
            raise ValueError("Mismatched audit keys")
        keys = pd.read_csv(keys_path)
        for r, label in zip(keys.itertuples(), y, strict=True):
            link = (r.asn_low, r.asn_high)
            path = tuple(map(int, r.as_path.split()))
            witness = tuple(map(int, r.base_as_path.split()))
            if (
                link in seen
                or link in reserved
                or r.base_as_path in bases
                or r.as_path in paths
                or r.as_path in forbidden
                or r.base_as_path in forbidden
            ):
                raise ValueError("Reused target or path")
            if (
                link != pair(*path[-2:])
                or witness != (path[:-1] if label else path)
                or len(set(path)) != len(path)
                or int(link not in graph) != label
                or (label and link in extra)
            ):
                raise ValueError("Incorrect target, witness or label")
            seen.add(link)
            bases.add(r.base_as_path)
            paths.add(r.as_path)
        splits[split] = set(keys.as_path) | set(keys.base_as_path)
    if not splits["train"].isdisjoint(splits["test"]):
        raise ValueError("Cross-split path reuse")
    required = bases.copy()
    with args.rib.open(encoding="ascii") as f:
        for line in f:
            required.discard(line.split("\t", 1)[0].strip())
    if required:
        raise ValueError("Missing historical witnesses")
    result = json.loads((models / "metrics.json").read_text())
    if result["model_sha256"] != sha256_file(models / "main_rf.npz"):
        raise ValueError("Model checksum mismatch")
    score = predict(models / "main_rf.npz", data)
    predictions = pd.read_csv(models / "test_predictions.csv", float_precision="round_trip")
    np.testing.assert_array_equal(predictions.label, y)
    np.testing.assert_array_equal(predictions.prediction, score >= 0.5)
    np.testing.assert_allclose(predictions.score, score, rtol=0, atol=1e-12)
    if evaluate(y, score) != result["metrics"]:
        raise ValueError("Metrics differ on replay")
    complete = (keys.cone_missing == 0) & (keys.peering_missing == 0)
    # Sensitivity to length bias in generated paths, keeping the classifier frozen.
    matched = []
    for _, group in keys.groupby(keys.as_path.str.count(" ")):
        negative = group.index[y.loc[group.index] == 0]
        positive = group.index[y.loc[group.index] == 1]
        size = min(len(negative), len(positive))
        matched.extend(negative[:size])
        matched.extend(positive[:size])
    report = dict(
        distinct_links=len(seen),
        verified_rib_witnesses=len(bases),
        reserved_links_checked=len(reserved),
        overlap_train_test=0,
        overlap_reserved=0,
        verified_test_predictions=len(score),
        complete_rows=dict(rows=int(complete.sum()), **evaluate(y[complete], score[complete])),
        matched_path_lengths=dict(rows=len(matched), **evaluate(y.iloc[matched], score[matched])),
    )
    print(json.dumps(report, indent=2))
    with (models / "audit.json").open("x", encoding="utf-8", newline="\n") as f:
        json.dump(report, f, indent=2)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("work", "graph", "previous", "irr", "rib", "aux-train", "aux-test", "candidates"):
        parser.add_argument("--" + name, type=Path, required=True)
    audit(parser.parse_args())
