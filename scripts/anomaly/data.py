"""Fixed experiment inputs, original holdouts and blinded line graph endpoints."""

import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.model_selection import train_test_split

from dfoh.ingestion.manifest import sha256_file

from ..main27.train import load_data
from ..main27.vote import EXPERIMENT

VOTES = EXPERIMENT.parent / "link_votes"
ROOT = EXPERIMENT.parent / "anomaly"
GRAPH = "endpoints.npz"


def inputs():
    manifest = json.loads((EXPERIMENT / "dataset.json").read_text())
    x, y = load_data(EXPERIMENT, "train", manifest)
    test, labels = load_data(EXPERIMENT, "test", manifest)
    observed = pd.read_csv(VOTES / "observed.csv.gz", float_precision="round_trip")
    cases = pd.read_csv(VOTES / "case_features.csv", float_precision="round_trip")
    fit, tune = train_test_split(
        np.arange(len(y)), test_size=0.25, random_state=manifest["seed"], stratify=y
    )
    normal = y.to_numpy() == 0
    use = fit[normal[fit]]
    cal = tune[normal[tune]]
    assert len(cal) == 7500 and len(use) == 22500
    frames = dict(
        reference=x.iloc[use],
        calibration=x.iloc[cal],
        test=test,
        observed=observed[x.columns],
        cases=cases[x.columns],
    )
    return manifest, frames, labels, observed, cases, x.iloc[fit], y.iloc[fit]


def prepare(keys, observed_csv, out):
    """Map endpoints that occur in the reference sample to opaque training vertex IDs."""
    manifest, frames, _, obs, cases, _, _ = inputs()

    def read(split):
        path = keys / f"{split}_keys.csv"
        if sha256_file(path) != manifest["splits"][split]["keys_sha256"]:
            raise ValueError(f"{split} key digest mismatch")
        return pd.read_csv(path)[["asn_low", "asn_high"]].to_numpy()

    train = read("train")
    if sha256_file(observed_csv) != manifest["inputs"]["candidates"]["sha256"]:
        raise ValueError("Wrong candidate export")
    detailed = pd.read_csv(observed_csv, float_precision="round_trip")
    np.testing.assert_array_equal(detailed[frames["test"].columns], frames["observed"])
    np.testing.assert_array_equal(pd.factorize(detailed.candidate_id)[0], obs.link_row)
    pairs = {
        e["event"]: sorted(e["terminal_pair"])
        for e in json.loads((VOTES / "historical.json").read_text())["events"]
    }
    endpoints = dict(
        reference=train[frames["reference"].index],
        calibration=train[frames["calibration"].index],
        test=read("test"),
        observed=detailed[["asn_low", "asn_high"]].to_numpy(),
        cases=np.array([pairs[e] for e in cases.event]),
    )
    seen = {tuple(row) for row in endpoints["reference"]}
    if len(seen) != 22500 or any(
        seen.intersection(map(tuple, rows)) for k, rows in endpoints.items() if k != "reference"
    ):
        raise ValueError("Reference overlap")
    ids = np.unique(endpoints["reference"])
    rng = np.random.default_rng(manifest["seed"])
    code = dict(zip(ids, rng.permutation(len(ids)) + 1, strict=True))
    out.mkdir(parents=True, exist_ok=True)
    with (out / GRAPH).open("xb") as file:
        np.savez_compressed(
            file,
            **{
                k: np.sort(
                    np.array([[code.get(i, 0) for i in row] for row in v], dtype=np.int32), axis=1
                )
                for k, v in endpoints.items()
            },
        )


def context(ref, source, query, *, leave_self_out=False):
    """Mean over reference links with a common endpoint. 0 denotes an unseen AS."""
    count = np.bincount(source.ravel())
    sums = np.zeros((len(count), ref.shape[1]))
    for side in source.T:
        np.add.at(sums, side, ref)
    neighbors = count[query].sum(axis=1)
    result = sums[query].sum(axis=1)
    if leave_self_out:
        # A reference link occurs in both of its endpoint neighborhoods.
        np.testing.assert_array_equal(source, query)
        neighbors -= 2
        result -= 2 * ref
    result[neighbors == 0] = 0
    return result / np.maximum(neighbors[:, None], 1), neighbors


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--keys", type=Path, required=True)
    p.add_argument("--observed", type=Path, required=True)
    p.add_argument("--out", type=Path, required=True)
    a = p.parse_args()
    prepare(a.keys, a.observed, a.out)
