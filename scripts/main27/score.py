"""Score CSV rows with the portable forest, without unpickling Python objects."""

import argparse
from pathlib import Path

import numpy as np
import pandas as pd

from dfoh.exports.full import FEATURES


def save_forest(forest, path):
    """Store only splits and class-one leaf probabilities in contiguous arrays."""
    if list(forest.feature_names_in_) != list(FEATURES) or list(forest.classes_) != [0, 1]:
        raise ValueError("Unexpected model schema")
    roots = []
    left = []
    right = []
    feature = []
    cut = []
    prob = []
    offset = 0
    for estimator in forest.estimators_:
        tree = estimator.tree_
        roots.append(offset)
        left.append(np.where(tree.children_left < 0, -1, tree.children_left + offset))
        right.append(np.where(tree.children_right < 0, -1, tree.children_right + offset))
        feature.append(tree.feature)
        cut.append(tree.threshold)
        classes = tree.value[:, 0, :]
        prob.append(classes[:, 1] / classes.sum(axis=1))
        offset += tree.node_count
    np.savez_compressed(
        path,
        columns=FEATURES,
        roots=np.array(roots, dtype=np.int32),
        left=np.concatenate(left).astype(np.int32),
        right=np.concatenate(right).astype(np.int32),
        feature=np.concatenate(feature).astype(np.int16),
        cut=np.concatenate(cut),
        prob=np.concatenate(prob),
    )


def predict(model, frame):
    if list(frame.columns) != list(FEATURES):
        raise ValueError("Expected the ordered 27 numeric features")
    x = frame.to_numpy(dtype=np.float32)
    if not np.isfinite(x).all():
        raise ValueError("Nonfinite data")
    with np.load(model, allow_pickle=False) as archive:
        if list(archive["columns"]) != list(FEATURES):
            raise ValueError("Unexpected model schema")
        roots, left, right, feature, cut, prob = (
            archive[k] for k in ("roots", "left", "right", "feature", "cut", "prob")
        )
    if len(roots) == 0 or not np.isfinite(prob).all() or (prob < 0).any() or (prob > 1).any():
        raise ValueError("Invalid forest")
    scores = np.zeros(len(frame))
    for root in roots:
        nodes = np.full(len(frame), root, dtype=np.int32)
        for _ in range(128):
            active = np.flatnonzero(left[nodes] != -1)
            if not len(active):
                break
            idx = nodes[active]
            go_left = x[active, feature[idx]] <= cut[idx]
            nodes[active] = np.where(go_left, left[idx], right[idx])
        else:
            raise ValueError("Invalid tree depth")
        scores += prob[nodes]
    return scores / len(roots)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--model", type=Path, required=True)
    parser.add_argument("--input", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    frame = pd.read_csv(args.input, float_precision="round_trip")
    scores = predict(args.model, frame[list(FEATURES)])
    result = frame[
        [c for c in ("candidate_id", "asn_low", "asn_high", "as_path", "label") if c in frame]
    ].copy()
    result["score"] = scores
    result["prediction"] = (scores >= 0.5).astype(int)
    result.to_csv(args.output, mode="x", index=False, lineterminator="\n")
