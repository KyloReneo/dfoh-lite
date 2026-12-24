"""Rebuild the three auxiliary forests from an offline, labelled training split."""

import argparse
import json
from datetime import datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

from dfoh.features.path_patterns import MODEL_INPUTS
from dfoh.ingestion.manifest import sha256_file


def train(source: Path, destination: Path, cutoff: datetime):
    import joblib
    import numpy as np
    import pandas as pd
    import sklearn
    from sklearn.ensemble import RandomForestClassifier

    if destination.exists() or cutoff.utcoffset() != timedelta(0):
        raise ValueError("Provide a new model directory and a timezone-aware UTC cutoff")
    digest = sha256_file(source)
    data = pd.read_csv(source)
    if set(data.label) != {0, 1} or not np.isfinite(data[MODEL_INPUTS["cone_degree"]]).all().all():
        raise ValueError("Require both labels 0 and 1 and finite degree/cone differences")
    if sha256_file(source) != digest:
        raise ValueError("Training data changed while reading")
    seed = 20240415
    destination.parent.mkdir(exist_ok=True, parents=True)
    with TemporaryDirectory(dir=destination.parent) as tmp:
        stage = Path(tmp) / "models"
        stage.mkdir()
        for name, cols in MODEL_INPUTS.items():
            forest = RandomForestClassifier(
                n_estimators=100,
                random_state=seed,
                n_jobs=1,
                max_depth=15 if name == "cone_degree" else 25,
                min_samples_leaf=3,
            )
            forest.fit(data[cols], data.label)
            joblib.dump(forest, stage / f"rf_{name}.joblib", compress=3)
        info = dict(
            columns=MODEL_INPUTS,
            sklearn=sklearn.__version__,
            seed=seed,
            cutoff_utc=cutoff.isoformat(),
            training_sha256=digest,
            rows=len(data),
            positive_label="1 = simulated forged origin",
        )
        (stage / "info.json").write_text(json.dumps(info, indent=2), encoding="utf-8")
        stage.rename(destination)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--train", type=Path, required=True)
    parser.add_argument("--output-directory", type=Path, required=True)
    parser.add_argument(
        "--cutoff-utc",
        type=datetime.fromisoformat,
        required=True,
        help="Exclusive training data cutoff, e.g. 2024-04-15T00:00:00Z",
    )
    args = parser.parse_args()
    train(args.train, args.output_directory, args.cutoff_utc)
