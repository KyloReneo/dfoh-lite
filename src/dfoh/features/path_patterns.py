"""Encode the last six AS-path differences for the three auxiliary forests."""

import csv
import json
from datetime import datetime
from pathlib import Path

from dfoh.exceptions import PipelineError
from dfoh.features.topological import Graph
from dfoh.ingestion.customer_cones import CUSTOMER_CONES
from dfoh.preprocessing.schemas import iter_rows, validate_parquet

DEGREE = [f"degree_{i}" for i in range(1, 7)]
CONE = [f"cone_{i}" for i in range(1, 7)]
MODEL_INPUTS = {
    "degree": DEGREE,
    "cone": CONE,
    "cone_degree": [col for pair in zip(CONE, DEGREE, strict=True) for col in pair],
}
MODEL_FILES = ["info.json", *(f"rf_{key}.joblib" for key in MODEL_INPUTS)]


def read_cones(source: Path, cutoff: datetime) -> dict[int, int]:
    result = {}
    if source.suffix == ".csv":
        with source.open(newline="", encoding="utf-8-sig") as f:
            for r in csv.DictReader(f):
                asn = int(r["asn"])
                if asn in result:
                    raise PipelineError("Duplicate ASRank record")
                result[asn] = int(r["cone"])
    else:
        validate_parquet(source, CUSTOMER_CONES)
        for r in iter_rows(source):
            if r["snapshot_date"] >= cutoff.date() or r["asn"] in result:
                raise PipelineError("Late or duplicate customer-cone record")
            result[r["asn"]] = r["customer_cone_size"]
    if not result or min(result.values()) < 0:
        raise PipelineError("Invalid or empty cone lookup")
    return result


def encode(path: tuple[int, ...], graph: Graph, cones: dict[int, int]) -> dict[str, int]:
    """The input is the normalized directed path, independent of sorted link keys."""
    values: dict[str, int] = {}
    for cols, seq in (
        (DEGREE, [len(graph.neighbors(a)) if graph.contains(a) else 1 for a in path]),
        (CONE, [cones.get(a, 1) for a in path]),
    ):
        delta = [x - y for x, y in zip(seq, seq[1:], strict=False)]
        values.update(zip(cols, ([0] * 6 + delta)[-6:], strict=True))
    values["degree_missing"] = sum(not graph.contains(a) for a in path)
    values["cone_missing"] = sum(a not in cones for a in path)
    return values


class PathScorer:
    """Only load locally trusted models. joblib deserialization can execute code."""

    def __init__(self, trusted_models: Path, cutoff: datetime):
        import joblib
        import sklearn

        info = json.loads((trusted_models / "info.json").read_text(encoding="utf-8"))
        if info["columns"] != MODEL_INPUTS or info["sklearn"] != sklearn.__version__:
            raise PipelineError("AS-path model schema or scikit-learn version mismatch")
        if datetime.fromisoformat(info["cutoff_utc"]) > cutoff:
            raise PipelineError("AS-path models postdate the observation cutoff")
        self.models = {}
        for name, cols in MODEL_INPUTS.items():
            model = joblib.load(trusted_models / f"rf_{name}.joblib")
            if list(model.feature_names_in_) != cols or list(model.classes_) != [0, 1]:
                raise PipelineError(f"Incorrect input order or class labels for {name}")
            model.n_jobs = 1
            self.models[name] = model

    def predict(self, records: list[dict[str, int]]) -> list[dict[str, float]]:
        import pandas as pd

        frame = pd.DataFrame(records)
        scores: list[dict[str, float]] = [{} for _ in records]
        for name, cols in MODEL_INPUTS.items():
            probs = self.models[name].predict_proba(frame[cols])[:, 1]
            for row, prob in zip(scores, probs, strict=True):
                if not 0 <= prob <= 1:
                    raise PipelineError("Invalid auxiliary probability")
                row[name] = float(prob)
        return scores
