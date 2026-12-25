"""Recompute all metrics and alarms from saved scores with no model deserialization."""

import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.metrics import confusion_matrix, f1_score, precision_score, roc_auc_score

from dfoh.ingestion.manifest import sha256_file

from ..main27.vote import verified_model
from .data import EXPERIMENT, GRAPH, ROOT, VOTES, inputs
from .run import MODELS, PATH_SCORES, threshold


def classify(labels, scores, cut):
    pred = scores >= cut
    tn, fp, fn, tp = map(int, confusion_matrix(labels, pred, labels=[0, 1]).ravel())
    return dict(
        tn=tn,
        fp=fp,
        fn=fn,
        tp=tp,
        tpr=tp / (tp + fn),
        fpr=fp / (tn + fp),
        precision=precision_score(labels, pred, zero_division=0),
        f1=f1_score(labels, pred, zero_division=0),
        auc=roc_auc_score(labels, scores),
    )


def votes(frame, groups, scores, cut):
    table = frame[groups].copy()
    table["positive_votes"] = (scores >= cut).astype("int64")
    defs = table.groupby(groups, sort=False)["positive_votes"]
    result = defs.agg(["size", "sum"]).rename(columns={"size": "paths", "sum": "positive_votes"})
    result["decision"] = np.where(result.positive_votes * 2 >= result.paths, "alert", "no_alert")
    return result.reset_index()


def observed_votes(frame, scores, cut):
    good = frame.passes_checks.to_numpy() == 1
    all_votes = votes(frame, ["link_row"], scores, cut)
    valid = votes(frame[good], ["link_row"], scores[good], cut)
    valid = valid.rename(
        columns={k: "checked_" + k for k in ("paths", "positive_votes", "decision")}
    )
    data = all_votes.merge(valid, on="link_row", how="left", validate="1:1")
    data["checked_decision"] = data.checked_decision.fillna("abstain")
    for col in ("checked_paths", "checked_positive_votes"):
        data[col] = data[col].fillna(0).astype("int64")
    return data


def reports(folder):
    meta = json.loads((folder / "run.json").read_text())
    for f in (
        folder / GRAPH,
        EXPERIMENT / "dataset.json",
        verified_model(),
        VOTES / "observed.csv.gz",
        VOTES / "case_features.csv",
    ):
        if sha256_file(f) != meta["inputs"][f.name]:
            raise ValueError(f"Unexpected input {f.name}")
    _, frames, labels, obs, cases, _, _ = inputs()
    original = pd.read_csv(EXPERIMENT / "test_predictions.csv", float_precision="round_trip")
    np.testing.assert_array_equal(labels, original.label)
    tables = {"metrics": [], "incidents": [], "links": []}
    with np.load(folder / "scores.npz", allow_pickle=False) as archive:
        if len(archive.files) != 48:
            raise ValueError("Incomplete score bundle")
        for width in (24, 27):
            cols = [k for k in frames["test"] if width == 27 or k not in PATH_SCORES]
            if meta["columns"][str(width)] != cols:
                raise ValueError("Unexpected feature set")
            for model in MODELS:
                key = f"{model}{width}"
                scores = {
                    k: archive[f"{key}_{k}"] for k in ("test", "calibration", "cases", "observed")
                }
                for k, v in scores.items():
                    if v.shape != (len(frames[k]),) or not np.isfinite(v).all():
                        raise ValueError(f"Invalid {key} {k} scores")
                cut = threshold(scores["calibration"])
                if cut != meta["models"][key]["cut"]:
                    raise ValueError("Calibration mismatch")
                if key == "RF27":
                    prev = pd.read_csv(VOTES / "path_scores.csv", float_precision="round_trip")
                    for k, old in (
                        ("test", original.score),
                        ("observed", prev.score),
                        ("cases", cases.score),
                    ):
                        np.testing.assert_allclose(scores[k], old, rtol=0, atol=1e-12)
                policies = {"calibrated": cut}
                if model == "RF":
                    policies["fixed"] = 0.5
                for rule, limit in policies.items():
                    spec = dict(features=width, model=model, rule=rule)
                    event = votes(cases, ["event", "source", "scenario"], scores["cases"], limit)
                    links = observed_votes(obs, scores["observed"], limit)
                    tables["incidents"].append(event.assign(**spec))
                    tables["links"].append(links.assign(**spec))
                    metric = dict(
                        **spec,
                        threshold=limit,
                        calibration_fpr=(scores["calibration"] >= limit).mean(),
                        **classify(labels, scores["test"], limit),
                        alerts=int(links.decision.eq("alert").sum()),
                        checked_alerts=int(links.checked_decision.eq("alert").sum()),
                        abstain=int(links.checked_decision.eq("abstain").sum()),
                    )
                    tables["metrics"].append(metric)
    return {
        k: pd.DataFrame(v) if k == "metrics" else pd.concat(v, ignore_index=True)
        for k, v in tables.items()
    }


def build(folder, check=False):
    for name, table in reports(folder).items():
        dest = folder / f"{name}.csv"
        if check:
            pd.testing.assert_frame_equal(
                pd.read_csv(dest, float_precision="round_trip"),
                table,
                atol=1e-12,
                rtol=0,
                check_dtype=False,
            )
        else:
            table.to_csv(dest, index=False, lineterminator="\n")
        print(name, len(table), "verified" if check else "written")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--folder", type=Path, default=ROOT)
    p.add_argument("--check", action="store_true")
    args = p.parse_args()
    build(args.folder, args.check)
