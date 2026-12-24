"""Recompute all scores and votes from the published features, offline."""

import json

import numpy as np
import pandas as pd

from dfoh.exports.full import FEATURES
from dfoh.ingestion.manifest import sha256_file

from .score import predict
from .vote import EXPERIMENT, stats, summarize, verified_model, vote

ROOT = EXPERIMENT.parent / "link_votes"


def verify(root=ROOT):
    model = verified_model()
    summary = json.loads((root / "summary.json").read_text())
    history = json.loads((root / "historical.json").read_text())
    if not sha256_file(model) == summary["model_sha256"] == history["model_sha256"]:
        raise ValueError("Frozen model mismatch")

    def read(name):
        return pd.read_csv(root / name, float_precision="round_trip")

    paths = read("observed.csv.gz")
    np.testing.assert_array_equal(paths.path_row, np.arange(len(paths)))
    paths["score"] = predict(model, paths[list(FEATURES)])
    paths["prediction"] = (paths.score >= 0.5).astype("int64")
    pd.testing.assert_frame_equal(
        paths[["path_row", "link_row", "score", "prediction"]],
        read("path_scores.csv"),
        atol=1e-12,
        rtol=0,
    )
    links = summarize(paths)
    pd.testing.assert_frame_equal(links, read("link_votes.csv"), atol=1e-12, rtol=0)
    if stats(paths, links) != summary["counts"]:
        raise ValueError("Vote totals differ")

    historic = read("case_features.csv")
    scores = predict(model, historic[list(FEATURES)])
    np.testing.assert_allclose(scores, historic.score, rtol=0, atol=1e-12)
    np.testing.assert_array_equal(scores >= 0.5, historic.prediction)
    groups = []
    for event in history["events"]:
        for source in ("reported", "rrc00"):
            rows = historic[(historic.event == event["event"]) & (historic.source == source)]
            expected_support = (
                len(event["reported_paths"])
                if source == "reported"
                else event["matching_announcements"]
            )
            variants = (
                {"bidi_0": 0, "bidi_1": 1}
                if event["missing_radb"]
                else {"observed": event["directions"]["bidi"]}
            )
            if set(variants) != set(event[source]):
                raise ValueError("Incomplete direction scenarios")
            for scenario, value in variants.items():
                subset = rows[rows.scenario == scenario]
                if subset.empty or subset.path_row.duplicated().any():
                    raise ValueError("Missing or repeated historical paths")
                if subset.support.sum() != expected_support or not subset.bidi.eq(value).all():
                    raise ValueError("Incorrect historical support or direction")
                all_rows = vote(subset.score)
                covered = vote(subset.loc[subset.complete, "score"])
                if event[source][scenario] != {"all": all_rows, "complete": covered}:
                    raise ValueError("Case votes differ")
                groups.append(
                    dict(event=event["event"], source=source, scenario=scenario, **all_rows)
                )
            if event["missing_radb"]:
                cols = rows.columns.difference(["bidi", "scenario", "score", "prediction"])
                pd.testing.assert_frame_equal(
                    rows.loc[rows.scenario == "bidi_0", cols].reset_index(drop=True),
                    rows.loc[rows.scenario == "bidi_1", cols].reset_index(drop=True),
                )
            for bit in (0, 1):
                features = subset[list(FEATURES)].assign(bidi=bit)
                if vote(predict(model, features)) != event["bidi_sensitivity"][source][str(bit)]:
                    raise ValueError("Direction sensitivity differs")
    pd.testing.assert_frame_equal(pd.DataFrame(groups), read("case_votes.csv"), atol=1e-12, rtol=0)
    if sum(g["paths"] for g in groups) != len(historic):
        raise ValueError("Unexpected historical data")
    distinct = len(historic.drop_duplicates(["event", "source", "path_row"]))
    print(
        f"Verified {len(paths)} candidate paths, {len(links)} links and {distinct} historical rows across {len(historic)} scores."
    )


if __name__ == "__main__":
    verify()
