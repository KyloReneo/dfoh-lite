"""Tune on a quarter of the training links, fit on the rest and evaluate once."""

import argparse
import gzip
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import joblib
import numpy as np
import pandas as pd
import sklearn
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import confusion_matrix, f1_score, precision_score, roc_auc_score
from sklearn.model_selection import GridSearchCV, StratifiedKFold, train_test_split

from dfoh.exports.full import FEATURES
from dfoh.ingestion.manifest import sha256_file

from .score import predict, save_forest


def load_data(folder, split, summary):
    meta = summary["splits"][split]
    file = folder / f"{split}_27.csv"
    packed = file.with_suffix(".csv.gz")
    if file.exists():
        digest = sha256_file(file)
    else:
        import hashlib

        file = packed
        with gzip.open(file, "rb") as f:
            digest = hashlib.file_digest(f, "sha256").hexdigest()
    if digest != meta["sha256"]:
        raise ValueError(f"{split} checksum mismatch")
    df = pd.read_csv(file, float_precision="round_trip")
    if (
        list(df.columns) != [*FEATURES, "label"]
        or len(df) != meta["rows"]
        or set(df.label) != {0, 1}
        or df.label.sum() != meta["positive"]
        or not np.isfinite(df.values).all()
    ):
        raise ValueError(f"Invalid {split} data")
    return df[list(FEATURES)], df.label


def evaluate(y, scores):
    predicted = (scores >= 0.5).astype(int)
    tn, fp, fn, tp = map(int, confusion_matrix(y, predicted, labels=[0, 1]).ravel())
    return dict(
        tn=tn,
        fp=fp,
        fn=fn,
        tp=tp,
        tpr=tp / (tp + fn),
        fpr=fp / (tn + fp),
        precision=float(precision_score(y, predicted, zero_division=0)),
        f1=float(f1_score(y, predicted)),
        auc=float(roc_auc_score(y, scores)),
    )


def train(folder, dest, jobs):
    if dest.exists():
        raise FileExistsError(dest)
    summary = json.loads((folder / "dataset.json").read_text())
    seed = summary["seed"]
    x, y = load_data(folder, "train", summary)
    fit, tune = train_test_split(np.arange(len(y)), test_size=0.25, random_state=seed, stratify=y)
    cv = StratifiedKFold(n_splits=4, shuffle=True, random_state=seed)
    params = dict(n_estimators=100, random_state=seed, n_jobs=jobs)
    grid = GridSearchCV(
        RandomForestClassifier(**params),
        {"max_depth": [12, 20], "min_samples_leaf": [1, 3], "max_features": ["sqrt", "log2"]},
        cv=cv,
        scoring="roc_auc",
        refit=False,
        error_score="raise",
        n_jobs=1,
    )
    print("Tuning on", len(tune), "links", flush=True)
    grid.fit(x.iloc[tune], y.iloc[tune])
    print("Fitting on", len(fit), "links", grid.best_params_, flush=True)
    model = RandomForestClassifier(**params, **grid.best_params_).fit(x.iloc[fit], y.iloc[fit])
    model.n_jobs = 1
    test, labels = load_data(folder, "test", summary)
    scores = model.predict_proba(test)[:, 1]
    result = dict(
        model="RandomForestClassifier",
        seed=seed,
        sklearn=sklearn.__version__,
        train=len(x),
        tune=len(tune),
        fit=len(fit),
        test=len(labels),
        threshold=0.5,
        n_estimators=model.n_estimators,
        best_params=grid.best_params_,
        cv_auc=float(grid.best_score_),
        metrics=evaluate(labels, scores),
        dataset_sha256=sha256_file(folder / "dataset.json"),
    )
    dest.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=dest.parent) as tmp:
        stage = Path(tmp) / "models"
        stage.mkdir()
        joblib.dump(model, stage / "main_rf.joblib", compress=3)
        save_forest(model, stage / "main_rf.npz")
        replay = predict(stage / "main_rf.npz", test)
        np.testing.assert_allclose(scores, replay, rtol=0, atol=1e-12)
        np.testing.assert_array_equal(scores >= 0.5, replay >= 0.5)
        result["portable_max_error"] = float(np.max(np.abs(scores - replay)))
        result["model_sha256"] = sha256_file(stage / "main_rf.npz")
        parts = np.full(len(x), "fit", dtype="U4")
        parts[tune] = "tune"
        pd.DataFrame(dict(row=np.arange(len(x)), partition=parts)).to_csv(
            stage / "partition.csv", index=False, lineterminator="\n"
        )
        pd.DataFrame(
            dict(label=labels, score=scores, prediction=(scores >= 0.5).astype(int))
        ).to_csv(stage / "test_predictions.csv", index=False, lineterminator="\n")
        pd.DataFrame(grid.cv_results_)[
            [
                "param_max_depth",
                "param_min_samples_leaf",
                "param_max_features",
                "mean_test_score",
                "std_test_score",
                "rank_test_score",
            ]
        ].to_csv(stage / "cv.csv", index=False, lineterminator="\n")
        pd.DataFrame(dict(feature=FEATURES, importance=model.feature_importances_)).sort_values(
            "importance", ascending=False
        ).to_csv(stage / "importance.csv", index=False, lineterminator="\n")
        (stage / "metrics.json").write_text(
            json.dumps(result, indent=2), encoding="utf-8", newline="\n"
        )
        stage.rename(dest)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--jobs", type=int, default=4)
    args = parser.parse_args()
    train(args.data, args.out, args.jobs)
