"""Fit novelty baselines on the original normal fitting rows. No incident tuning."""

import argparse
import json
import platform
import shutil
from pathlib import Path

import joblib
import numpy as np
import scipy
import sklearn
from sklearn.ensemble import IsolationForest, RandomForestClassifier
from sklearn.neighbors import LocalOutlierFactor
from sklearn.neural_network import MLPRegressor
from sklearn.preprocessing import QuantileTransformer
from sklearn.svm import OneClassSVM
from threadpoolctl import threadpool_limits

from dfoh.ingestion.manifest import sha256_file

from ..main27.score import predict
from ..main27.vote import verified_model
from .data import EXPERIMENT, GRAPH, ROOT, VOTES, context, inputs

PATH_SCORES = {"degree", "cone", "cone_degree"}
MODELS = ("IForest", "LOF", "OCSVM", "AE", "GraphAE", "RF")


def threshold(calibration, rate=0.02):
    """Use >= with the first excluded rank moved up one ULP. Avoid splitting ties."""
    if len(calibration) == 0 or not np.isfinite(calibration).all() or not 0 < rate < 1:
        raise ValueError("Invalid calibration")
    rank = int(len(calibration) * rate)
    return float(np.nextafter(np.sort(calibration)[::-1][rank], np.inf))


def estimators(seed):
    neural = dict(
        hidden_layer_sizes=(32, 8, 32),
        activation="relu",
        solver="adam",
        batch_size=256,
        random_state=seed,
        early_stopping=True,
        validation_fraction=0.1,
        max_iter=1000,
        n_iter_no_change=10,
        tol=0.0001,
    )
    return dict(
        IForest=IsolationForest(n_estimators=300, max_samples=512, random_state=seed, n_jobs=2),
        LOF=LocalOutlierFactor(n_neighbors=35, novelty=True, algorithm="brute", n_jobs=1),
        OCSVM=OneClassSVM(kernel="rbf", gamma="scale", nu=0.02, cache_size=512),
        AE=MLPRegressor(**neural),
        GraphAE=MLPRegressor(**neural),
    )


def calibrate_and_score(score, batches, key, report, results):
    for part in ("calibration", "test", "observed", "cases"):
        values = score(batches[part])
        if not np.isfinite(values).all():
            raise ValueError("Nonfinite score")
        if part == "calibration":
            cut = threshold(values)
            report[key]["cut"] = cut
            report[key]["calibration_alerts"] = int((values >= cut).sum())
        results[f"{key}_{part}"] = values
    print(key, report[key], flush=True)


def run(graph, out, save):
    manifest, frames, _, _, _, x, y = inputs()
    seed = manifest["seed"]
    with np.load(graph, allow_pickle=False) as g:
        pairs = {key: g[key] for key in frames}
    digest = {
        f.name: sha256_file(f)
        for f in (
            graph,
            EXPERIMENT / "dataset.json",
            verified_model(),
            VOTES / "observed.csv.gz",
            VOTES / "case_features.csv",
        )
    }
    out.mkdir(parents=True, exist_ok=False)
    shutil.copyfile(graph, out / GRAPH)
    if save:
        save.mkdir(parents=True, exist_ok=False)
    meta = dict(
        inputs=digest,
        seed=seed,
        python=platform.python_version(),
        numpy=np.__version__,
        sklearn=sklearn.__version__,
        scipy=scipy.__version__,
        models={},
        columns={},
        coverage={},
    )
    report = meta["models"]
    results = {}
    for width in (24, 27):
        cols = [k for k in x.columns if width == 27 or k not in PATH_SCORES]
        assert len(cols) == width
        meta["columns"][width] = cols
        raw = {k: v[cols] for k, v in frames.items()}
        scale = QuantileTransformer(
            n_quantiles=1000,
            subsample=len(raw["reference"]),
            output_distribution="normal",
            random_state=seed,
        )
        scale.fit(raw["reference"])
        z = {k: np.clip(scale.transform(v), -3, 3) for k, v in raw.items()}
        encoded = {}
        for k, v in z.items():
            pooled, n = context(
                z["reference"], pairs["reference"], pairs[k], leave_self_out=k == "reference"
            )
            encoded[k] = np.column_stack([v, pooled])
            meta["coverage"][k] = {"rows": len(v), "isolated": int((n == 0).sum())}
        if save:
            joblib.dump(scale, save / f"scale{width}.joblib")
        for model, est in estimators(seed).items():
            key = f"{model}{width}"
            report[key] = {}
            print("Fitting", key, flush=True)
            data = encoded if model == "GraphAE" else z
            if model in ("AE", "GraphAE"):
                est.fit(data["reference"], z["reference"])
                report[key]["epochs"] = est.n_iter_

                def score(a, net=est, d=width):
                    return ((net.predict(a) - a[:, :d]) ** 2).mean(axis=1)
            else:
                est.fit(data["reference"])

                def score(a, detector=est):
                    return -detector.score_samples(a)

            calibrate_and_score(score, data, key, report, results)
            if save:
                joblib.dump(est, save / f"{key}.joblib", compress=2)
        key = f"RF{width}"
        report[key] = {}
        if width == 24:
            config = json.loads((EXPERIMENT / "metrics.json").read_text())
            rf = RandomForestClassifier(
                n_estimators=config["n_estimators"],
                random_state=seed,
                n_jobs=2,
                **config["best_params"],
            ).fit(x[cols], y)

            def benchmark(a, forest=rf):
                return forest.predict_proba(a)[:, 1]

            if save:
                joblib.dump(rf, save / f"{key}.joblib", compress=2)
        else:
            frozen = verified_model()

            def benchmark(a, path=frozen):
                return predict(path, a)

        calibrate_and_score(benchmark, raw, key, report, results)
        np.savez_compressed(out / "scores.npz", **results)
        (out / "run.json").write_text(
            json.dumps(meta, indent=2) + "\n", encoding="utf-8", newline="\n"
        )


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--graph", type=Path, default=ROOT / GRAPH)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--save", type=Path)
    args = p.parse_args()
    with threadpool_limits(limits=1):
        run(args.graph, args.out, args.save)
