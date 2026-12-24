"""Retrospective positive controls with a frozen 2024 model and 2022 inputs."""

import argparse
import json
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

import pandas as pd

from dfoh.exports.full import FEATURES
from dfoh.features.bidirectionality import evidence_flags, registered_directions
from dfoh.features.path_patterns import MODEL_FILES, PathScorer, encode, read_cones
from dfoh.features.peering import PEERING, load_attributes, peering_features
from dfoh.features.topological import FEATURE_NAMES, FeatureComputer, TopologyGraph
from dfoh.ingestion.manifest import sha256_file
from dfoh.preprocessing.aspath import normalize_as_path

from .fetch_replay import DATES
from .sample import edges, pair, records
from .score import predict
from .vote import EXPERIMENT, verified_model, vote

CASES = Path(__file__).with_name("cases.json")


def evidence(raw, case):
    import pybgpkit_parser as bgp

    start = datetime.fromisoformat(case["reported_start"])
    window = start.replace(minute=start.minute // 5 * 5, second=0, microsecond=0)
    target = tuple(case["terminal_pair"])
    paths = Counter()
    stamps = []
    files = []
    for stamp in (window, window + timedelta(minutes=5)):
        source = raw / stamp.strftime("updates.%Y%m%d.%H%M.gz")
        files.append(source)
        for elem in bgp.Parser(str(source.resolve()), filters={"prefix": case["prefix"]}):
            if elem.elem_type != "A" or str(elem.prefix) != case["prefix"]:
                continue
            if (
                not window.timestamp()
                <= elem.timestamp
                < (window + timedelta(minutes=10)).timestamp()
            ):
                continue
            path = normalize_as_path(elem.as_path).normalized_path
            if path[-2:] == target:
                paths[path] += 1
                stamps.append(elem.timestamp)
    if not paths:
        raise ValueError(f"No matching archived announcements for {case['event']}")
    return (
        paths,
        files,
        dict(
            collector="rrc00",
            window_start=window.isoformat(),
            window_end_exclusive=(window + timedelta(minutes=10)).isoformat(),
            first_announcement=datetime.fromtimestamp(min(stamps), UTC).isoformat(),
            last_announcement=datetime.fromtimestamp(max(stamps), UTC).isoformat(),
            matching_announcements=len(stamps),
            distinct_paths=len(paths),
        ),
    )


def validate_exclusions(args, cases, summary):
    targets = {pair(*c["terminal_pair"]) for c in cases}
    for path, expected in [
        (args.aux_train, summary["inputs"]["aux_train"]["sha256"]),
        (args.aux_test, summary["inputs"]["aux_test"]["sha256"]),
        (args.observed, summary["inputs"]["candidates"]["sha256"]),
        *[
            (args.dataset / f"{split}_keys.csv", summary["splits"][split]["keys_sha256"])
            for split in ("train", "test")
        ],
    ]:
        if sha256_file(path) != expected:
            raise ValueError(f"Incorrect exclusion file {path.name}")
        if any(pair(int(r["asn_low"]), int(r["asn_high"])) in targets for r in records(path)):
            raise ValueError("Historical target overlaps a training, test or observed link")


def sensitivity(table, model):
    """Keep 26 measurements fixed and check both possible direction flags."""
    data = table[list(FEATURES)].copy()
    result = {}
    for bit in (0, 1):
        data["bidi"] = bit
        result[str(bit)] = vote(predict(model, data))
    return result


def replay(case, raw, graphs, scorer, model, *, bound_missing_radb=False):
    day = datetime.fromisoformat(case["reported_start"]).astimezone(UTC).strftime("%Y%m%d")
    cutoff = datetime.strptime(day, "%Y%m%d").replace(tzinfo=UTC)
    month, date, pdb, org = next(d for d in DATES if day == "2022" + d[0] + d[1])
    target = tuple(case["terminal_pair"])
    link = pair(*target)
    directory = graphs / day
    graph_meta = json.loads((directory / "graph.json").read_text())
    if graph_meta["date"] != day:
        raise ValueError("Wrong baseline day")
    for name, digest in graph_meta["sha256"].items():
        folder = directory if name.endswith(".tsv") else raw
        if sha256_file(folder / name) != digest:
            raise ValueError("Historical graph provenance mismatch")
    graph = TopologyGraph(edges(directory / "links.tsv"))
    topology = FeatureComputer(graph).compute(*link)
    if topology.edge_preexisting:
        raise ValueError("Incident link already present in opening graph")
    known = {tuple(map(int, p.split())): 1 for p in case["reported_paths"]}
    if len(known) != len(case["reported_paths"]) or any(p[-2:] != target for p in known):
        raise ValueError("Invalid reported path")
    archived, updates, meta = evidence(raw, case)
    meta.update(case)
    meta["reported_paths_also_seen_at_rrc00"] = len(known.keys() & archived.keys())
    meta["graph"] = graph_meta
    meta["topology_fallback"] = topology.before_fallback
    as_org = raw / f"2022{org}01.as-org2info.jsonl.gz"
    peeringdb = raw / f"peeringdb_2_dump_2022_{month}_{pdb}.json"
    radb = raw / f"radb.db.22{month}{int(date) - 1:02}.gz"
    rank = raw / f"asrank-2022{month}01.csv"
    inputs = [as_org, peeringdb, rank, *updates]
    bounded = bound_missing_radb and not radb.is_file()
    if not bounded:
        inputs.append(radb)
    meta["sha256"] = {p.name: sha256_file(p) for p in inputs}
    attrs = load_attributes(peeringdb, as_org, cutoff)
    peers = peering_features(graph, {link}, attrs)[link]
    cones = read_cones(rank, cutoff)
    directions = {target}
    with (directory / "directed.tsv").open() as f:
        for line in f:
            a, b = map(int, line.split())
            if pair(a, b) == link:
                directions.add((a, b))
    policies = set() if bounded else registered_directions(radb, {link})
    flags = evidence_flags(link, directions, policies)
    if bounded:
        flags.update(radb_low_high=None, radb_high_low=None, bidi=None)
    meta["missing_radb"] = radb.name if bounded else None
    meta["directions"] = flags
    meta["missing_peering"] = [k for k in PEERING if peers[k] < 0]
    results = []
    meta["bidi_sensitivity"] = {}
    for source, paths in (("reported", known), ("rrc00", archived)):
        ordered = sorted(paths)
        encoded = [encode(p, graph, cones) for p in ordered]
        scores = scorer.predict(encoded)
        rows = []
        for i, (path, values, score) in enumerate(zip(ordered, encoded, scores, strict=True)):
            rows.append(
                dict(
                    event=case["event"],
                    source=source,
                    path_row=i,
                    as_path=" ".join(map(str, path)),
                    support=paths[path],
                    degree_missing=values["degree_missing"],
                    cone_missing=values["cone_missing"],
                    **dict(zip(FEATURE_NAMES, topology.values, strict=True)),
                    **score,
                    **peers,
                    bidi=flags["bidi"],
                )
            )
        table = pd.DataFrame(rows)
        meta["bidi_sensitivity"][source] = sensitivity(table, model)
        table["complete"] = (
            table.degree_missing.eq(0)
            & table.cone_missing.eq(0)
            & (not meta["missing_peering"])
            & (topology.before_fallback is None)
        )
        meta[source] = {}
        variants = {"bidi_0": 0, "bidi_1": 1} if bounded else {"observed": flags["bidi"]}
        for scenario, bit in variants.items():
            trial = table.assign(scenario=scenario, bidi=bit)
            trial["score"] = predict(model, trial[list(FEATURES)])
            trial["prediction"] = (trial.score >= 0.5).astype(int)
            meta[source][scenario] = {
                "all": vote(trial.score),
                "complete": vote(trial.loc[trial.complete, "score"]),
            }
            results.append(trial)
    print(case["event"], meta["reported"], meta["rrc00"], flush=True)
    return meta, pd.concat(results, ignore_index=True)


def run(args):
    if args.out.exists():
        raise FileExistsError(args.out)
    model = verified_model()
    summary = json.loads((EXPERIMENT / "dataset.json").read_text())
    cases = json.loads(CASES.read_text())
    validate_exclusions(args, cases, summary)
    for name in MODEL_FILES:
        if sha256_file(args.trusted_models / name) != summary["inputs"][name]["sha256"]:
            raise ValueError("Auxiliary model mismatch")
    # Explicitly load the frozen model vintage. The case input date is separate.
    scorer = PathScorer(args.trusted_models, datetime.fromisoformat(summary["cutoff"]))
    audit = dict(
        model_sha256=sha256_file(model),
        model_vintage=summary["cutoff"],
        mode="retrospective_positive_controls",
        target_overlap=0,
        events=[],
    )
    tables = []
    for case in cases:
        info, table = replay(
            case, args.raw, args.graphs, scorer, model, bound_missing_radb=args.bound_missing_radb
        )
        audit["events"].append(info)
        tables.append(table)
    paths = pd.concat(tables, ignore_index=True)
    decisions = [
        dict(event=e["event"], source=s, scenario=scenario, **result["all"])
        for e in audit["events"]
        for s in ("reported", "rrc00")
        for scenario, result in e[s].items()
    ]
    args.out.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=args.out.parent) as tmp:
        stage = Path(tmp) / "replay"
        stage.mkdir()
        public = stage / "publish"
        public.mkdir()
        paths.to_csv(stage / "historical_paths.csv", index=False, lineterminator="\n")
        paths.drop(columns="as_path").to_csv(
            public / "case_features.csv", index=False, lineterminator="\n"
        )
        pd.DataFrame(decisions).to_csv(public / "case_votes.csv", index=False, lineterminator="\n")
        (public / "historical.json").write_text(
            json.dumps(audit, indent=2), encoding="utf-8", newline="\n"
        )
        stage.rename(args.out)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument(
        "--bound-missing-radb",
        action="store_true",
        help="If an archive is absent, report both direction scenarios separately.",
    )
    for name in (
        "raw",
        "graphs",
        "trusted-models",
        "dataset",
        "aux-train",
        "aux-test",
        "observed",
        "out",
    ):
        p.add_argument("--" + name, type=Path, required=True)
    run(p.parse_args())
