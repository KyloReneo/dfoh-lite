"""Frozen model scoring and one vote per distinct candidate / directed path."""

import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
import pandas as pd

from dfoh.exports.full import FEATURES
from dfoh.ingestion.manifest import sha256_file

from .score import predict

EXPERIMENT = Path(__file__).resolve().parents[2] / "experiments" / "main27"


def verified_model(folder=EXPERIMENT):
    metrics = json.loads((folder / "metrics.json").read_text())
    model = folder / "main_rf.npz"
    if (
        sha256_file(model) != metrics["model_sha256"]
        or metrics["threshold"] != 0.5
        or sha256_file(folder / "dataset.json") != metrics["dataset_sha256"]
    ):
        raise ValueError("Unexpected model, threshold or experiment")
    return model


def vote(scores):
    """Empty checked sets abstain. A tie raises an alert per section 6.3.1."""
    scores = np.asarray(scores, dtype=float)
    if scores.ndim != 1 or not np.isfinite(scores).all() or ((scores < 0) | (scores > 1)).any():
        raise ValueError("Invalid path scores")
    total = len(scores)
    positives = int((scores >= 0.5).sum())
    return dict(
        paths=total,
        positive_votes=positives,
        vote_share=positives / total if total else None,
        tie=bool(total and 2 * positives == total),
        decision=("alert" if 2 * positives >= total else "no_alert") if total else "abstain",
    )


def summarize(paths):
    rows = []
    for number, group in paths.groupby("link_row", sort=True):
        checked = group[group.passes_checks == 1]
        decision = vote(group.score)
        filtered = vote(checked.score)
        rows.append(
            dict(
                link_row=number,
                **decision,
                **{"checked_" + k: v for k, v in filtered.items()},
                max_score=group.score.max(),
                mean_score=group.score.mean(),
                observations=int(group.path_observation_count.sum()),
            )
        )
    return pd.DataFrame(rows)


def score_rows(frame, model):
    if (
        frame.empty
        or frame.duplicated(["candidate_id", "as_path"]).any()
        or not frame.passes_checks.isin([0, 1]).all()
        or frame.candidate_id.isna().any()
        or frame.as_path.isna().any()
        or (frame.path_observation_count < 1).any()
    ):
        raise ValueError("Missing or repeated candidate/path, quality flag or support")
    keys = frame[["candidate_id", "asn_low", "asn_high"]].drop_duplicates().reset_index(drop=True)
    if (
        keys.candidate_id.duplicated().any()
        or keys.duplicated(["asn_low", "asn_high"]).any()
        or (keys.asn_low >= keys.asn_high).any()
    ):
        raise ValueError("Ambiguous link identity")
    for row in frame.itertuples():
        p = tuple(map(int, row.as_path.split()))
        i = row.hop_index
        if (
            row.as_path != " ".join(map(str, p))
            or i < 0
            or i + 1 >= len(p)
            or tuple(sorted(p[i : i + 2])) != (row.asn_low, row.asn_high)
        ):
            raise ValueError("Noncanonical path or incorrect candidate hop")
    keys.insert(0, "link_row", np.arange(len(keys)))
    paths = frame.copy()
    paths.insert(0, "link_row", frame.candidate_id.map(keys.set_index("candidate_id").link_row))
    paths.insert(0, "path_row", np.arange(len(paths)))
    paths["score"] = predict(model, frame[list(FEATURES)])
    paths["prediction"] = (paths.score >= 0.5).astype(int)
    links = keys.merge(summarize(paths), on="link_row", validate="1:1")
    return paths, links


def stats(paths, links):
    selected = links.decision == "alert"
    kept = links.checked_decision == "alert"
    missing = links.checked_decision == "abstain"
    return dict(
        links=len(links),
        paths=len(paths),
        positive_paths=int(paths.prediction.sum()),
        alerts=int(selected.sum()),
        no_alerts=int((~selected).sum()),
        ties=int(links.tie.sum()),
        single_path_alerts=int((selected & (links.paths == 1)).sum()),
        checked_paths=int(paths.passes_checks.sum()),
        checked_links=int((~missing).sum()),
        checked_alerts=int(kept.sum()),
        checked_single_path_alerts=int((kept & links.checked_paths.eq(1)).sum()),
        checked_multi_path_majority=int(
            (kept & links.checked_paths.gt(1) & ~links.checked_tie).sum()
        ),
        checked_no_alerts=int((~kept & ~missing).sum()),
        checked_ties=int(links.checked_tie.sum()),
        abstained=int(missing.sum()),
        alerts_without_checked_paths=int((selected & missing).sum()),
        changed_decisions_on_covered_links=int(((selected != kept) & ~missing).sum()),
    )


def run(source, out, index):
    if out.exists():
        raise FileExistsError(out)
    info = json.loads((EXPERIMENT / "dataset.json").read_text())
    if sha256_file(source) != info["inputs"]["candidates"]["sha256"]:
        raise ValueError("This replay requires the exact reserved candidate export")
    model = verified_model()
    frame = pd.read_csv(source, float_precision="round_trip")
    paths, links = score_rows(frame, model)
    support = frame.groupby("candidate_id").path_observation_count.transform("sum")
    if not support.equals(frame.observation_count):
        raise ValueError("Path observation totals disagree")
    counts = stats(paths, links)
    if counts["links"] != 647 or counts["paths"] != 4593:
        raise ValueError("Incomplete RRC00 replay")
    catalog = pd.read_csv(index, dtype=str)
    month = pd.to_datetime(frame.first_seen, utc=True).dt.strftime("%Y%m").unique().tolist()
    candidates = catalog[catalog.event_month.isin(month)]
    if not candidates.empty:
        raise ValueError(
            "Catalog contains events in this month. Check exact windows and prefixes manually."
        )
    report = dict(
        counts=counts,
        model_sha256=sha256_file(model),
        input_sha256=sha256_file(source),
        first_seen=frame.first_seen.min(),
        last_seen=frame.last_seen.max(),
        catalog=dict(
            source="https://github.com/li-ch/bgp-incidents",
            sha256=sha256_file(index),
            records=len(catalog),
            months=month,
            same_month_records=len(candidates),
        ),
        label_status="unverified",
        threshold=0.5,
        min_vote_share=0.5,
    )
    out.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=out.parent) as tmp:
        stage = Path(tmp) / "scores"
        stage.mkdir()
        public = stage / "publish"
        public.mkdir()
        reduced = paths[
            ["path_row", "link_row", "path_observation_count", "passes_checks", *FEATURES]
        ]
        reduced.to_csv(
            public / "observed.csv.gz",
            index=False,
            lineterminator="\n",
            compression={"method": "gzip", "mtime": 0},
        )
        paths[["path_row", "link_row", "score", "prediction"]].to_csv(
            public / "path_scores.csv", index=False, lineterminator="\n"
        )
        links.drop(columns=["candidate_id", "asn_low", "asn_high"]).to_csv(
            public / "link_votes.csv", index=False, lineterminator="\n"
        )
        paths.to_csv(stage / "path_scores.csv", index=False, lineterminator="\n")
        links.to_csv(stage / "link_votes.csv", index=False, lineterminator="\n")
        for col, name in (("decision", "alerts"), ("checked_decision", "checked_alerts")):
            links[links[col] == "alert"].sort_values(
                ["checked_positive_votes", "positive_votes", "link_row"],
                ascending=[False, False, True],
            ).to_csv(stage / f"{name}.csv", index=False, lineterminator="\n")
        links[links.checked_decision == "abstain"].to_csv(
            stage / "needs_data.csv", index=False, lineterminator="\n"
        )
        review = links[
            (links.checked_decision == "alert") & links.checked_paths.gt(1) & ~links.checked_tie
        ].sort_values(["checked_positive_votes", "checked_vote_share"], ascending=False)
        review.to_csv(stage / "multi_path_majority.csv", index=False, lineterminator="\n")
        (public / "summary.json").write_text(
            json.dumps(report, indent=2), encoding="utf-8", newline="\n"
        )
        stage.rename(out)
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--input", type=Path, required=True)
    p.add_argument("--index", type=Path, required=True)
    p.add_argument("--out", type=Path, required=True)
    args = p.parse_args()
    run(args.input, args.out, args.index)
