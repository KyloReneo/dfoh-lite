"""Join masked topology, path scores, neighbor distances and direction evidence."""

import argparse
import json
import math
from collections import Counter
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
import pandas as pd

from dfoh.exports.full import FEATURES
from dfoh.features.bidirectionality import registered_directions
from dfoh.features.path_patterns import MODEL_FILES, PathScorer, encode, read_cones
from dfoh.features.peering import PEERING, load_attributes
from dfoh.features.topological import FEATURE_NAMES, TopologyGraph, _EdgeView
from dfoh.ingestion.manifest import sha256_file

from .sample import edges
from .topology import verified_samples


def masked_distance(left, right, remove_left, remove_right):
    """Cosine after subtracting the opposite endpoint from each histogram."""
    a, norm_a = left
    b, norm_b = right
    norm_a -= sum(2 * a[k] - 1 for k in remove_left)
    norm_b -= sum(2 * b[k] - 1 for k in remove_right)
    if not norm_a or not norm_b:
        return -1.0
    if len(a) > len(b):
        a, b, remove_left, remove_right = b, a, remove_right, remove_left
    dot = sum((v - (k in remove_left)) * (b.get(k, 0) - (k in remove_right)) for k, v in a.items())
    return max(0.0, min(1.0, 1.0 - dot / math.sqrt(norm_a * norm_b)))


def distances(graph, pairs, attributes):
    nodes = {n for edge in pairs for n in edge}
    empty = frozenset()
    for name, mapping in zip(PEERING, attributes, strict=True):
        vectors = {}
        for node in nodes:
            vec = Counter(k for v in graph.neighbors(node) for k in mapping.get(v, empty))
            vectors[node] = (vec, sum(x * x for x in vec.values()))
        column = []
        for a, b in pairs:
            existing = b in graph.neighbors(a)
            column.append(
                masked_distance(
                    vectors[a],
                    vectors[b],
                    mapping.get(b, empty) if existing else empty,
                    mapping.get(a, empty) if existing else empty,
                )
            )
        yield name, column


def run(args):
    summary, rows = verified_samples(args.work)
    if args.out.exists():
        raise FileExistsError(args.out)
    for name in ("graph", "cones"):
        if sha256_file(getattr(args, name)) != summary["inputs"][name]["sha256"]:
            raise ValueError(f"{name} changed after sampling")
    pairs = [(int(r["asn_low"]), int(r["asn_high"])) for r in rows]
    with np.load(args.work / "delta.npz", allow_pickle=False) as delta:
        if (
            delta["sample_hash"].item() != summary["samples_sha256"]
            or list(delta["columns"]) != list(FEATURE_NAMES)
            or not np.array_equal(delta["pairs"], pairs)
        ):
            raise ValueError("Topology mismatch")
        data = pd.DataFrame(delta["values"], columns=FEATURE_NAMES)
        summary["topology_parity_checks"] = int(delta["verified"].item())
    graph = TopologyGraph(edges(args.graph))
    cutoff = args.cutoff_utc
    if cutoff.utcoffset() is None:
        raise ValueError("A timezone-aware cutoff is required")
    info = json.loads((args.trusted_models / "info.json").read_text())
    if info["training_sha256"] != summary["inputs"]["aux_train"]["sha256"]:
        raise ValueError("Auxiliary exclusion set differs from model training file")
    scorer = PathScorer(args.trusted_models, cutoff)
    cones = read_cones(args.cones, cutoff)
    scores = []
    missing = []
    print("Scoring distinct paths", flush=True)
    for i in range(0, len(rows), 2048):
        batch = []
        for row, (a, b) in zip(rows[i : i + 2048], pairs[i : i + 2048], strict=True):
            view = _EdgeView(graph, a, b, present=False) if b in graph.neighbors(a) else graph
            values = encode(tuple(map(int, row["as_path"].split())), view, cones)
            missing.append(values["cone_missing"])
            batch.append(values)
        scores.extend(scorer.predict(batch))
    data = pd.concat([data, pd.DataFrame(scores)], axis=1)
    print("Computing one-hop distances", flush=True)
    for name, values in distances(
        graph, pairs, load_attributes(args.peeringdb, args.as_org, cutoff)
    ):
        data[name] = values
    print("Combining observed directions and RADb", flush=True)
    policies = registered_directions(args.radb, set(pairs))
    data["bidi"] = [
        int(
            (int(r["bgp_low_high"]) or (a, b) in policies)
            and (int(r["bgp_high_low"]) or (b, a) in policies)
        )
        for (a, b), r in zip(pairs, rows, strict=True)
    ]
    if tuple(data.columns) != FEATURES or not np.isfinite(data.values).all():
        raise ValueError("Invalid feature matrix")
    data["label"] = [int(r["label"]) for r in rows]
    ids = pd.DataFrame(rows)[["split", "asn_low", "asn_high", "as_path", "base_as_path"]]
    ids["cone_missing"] = missing
    ids["peering_missing"] = (data[list(PEERING)] < 0).sum(axis=1)
    summary["cutoff"] = cutoff.isoformat()
    extra = {
        "peeringdb": args.peeringdb,
        "as_org": args.as_org,
        "radb": args.radb,
        **{name: args.trusted_models / name for name in MODEL_FILES},
    }
    for name, path in extra.items():
        summary["inputs"][name] = dict(name=path.name, sha256=sha256_file(path))
    summary["splits"] = {}
    args.out.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=args.out.parent) as tmp:
        stage = Path(tmp) / "dataset"
        stage.mkdir()
        for split in ("train", "test"):
            idx = ids.split == split
            matrix = data.loc[idx]
            keys = ids.loc[idx].drop(columns="split")
            file = stage / f"{split}_27.csv"
            matrix.to_csv(file, index=False, lineterminator="\n")
            keys.to_csv(stage / f"{split}_keys.csv", index=False, lineterminator="\n")
            summary["splits"][split] = dict(
                sha256=sha256_file(file),
                keys_sha256=sha256_file(stage / f"{split}_keys.csv"),
                rows=len(matrix),
                positive=int(matrix.label.sum()),
                missing_cone=int((keys.cone_missing > 0).sum()),
                missing_peering=int((keys.peering_missing > 0).sum()),
                bidirectional=int(matrix.bidi.sum()),
            )
        (stage / "dataset.json").write_text(
            json.dumps(summary, indent=2), encoding="utf-8", newline="\n"
        )
        stage.rename(args.out)
    print(summary["splits"], flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("graph", "cones", "peeringdb", "as-org", "radb", "trusted-models", "work", "out"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--cutoff-utc", type=datetime.fromisoformat, required=True)
    run(parser.parse_args())
