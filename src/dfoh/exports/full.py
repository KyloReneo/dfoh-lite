"""Offline, window-level export of the 27 features for each distinct link/path."""

import csv
import re
from contextlib import ExitStack
from datetime import date
from itertools import islice
from pathlib import Path
from tempfile import TemporaryDirectory

from dfoh.config import Config
from dfoh.exceptions import PipelineError
from dfoh.exports.ml_topological import METADATA, validate_ml_csv
from dfoh.exports.path_evidence import group_paths
from dfoh.features.bidirectionality import evidence_flags, registered_directions
from dfoh.features.path_patterns import MODEL_FILES, MODEL_INPUTS, PathScorer, encode, read_cones
from dfoh.features.peering import PEERING, load_attributes, peering_features
from dfoh.features.topological import FEATURE_NAMES, TopologyGraph
from dfoh.graph.builder import validate_topology_publication
from dfoh.ingestion.manifest import read_json, sha256_file, write_json
from dfoh.preprocessing.schemas import iter_rows

FEATURES = (*FEATURE_NAMES, *MODEL_INPUTS, *PEERING, "bidi")
KEYS = ("candidate_id", "asn_low", "asn_high", "as_path")
DETAILS = (
    *METADATA,
    "as_path",
    "hop_index",
    "first_seen_utc",
    "last_seen_utc",
    "path_observation_count",
    "origin_adjacent",
    "in_last_six",
    "topology_ok",
    "degree_missing",
    "cone_missing",
    "bgp_low_high",
    "bgp_high_low",
    "radb_low_high",
    "radb_high_low",
    "passes_checks",
    *FEATURES,
)


def _graph(source: Path, config: Config) -> TopologyGraph:
    if source.suffix == ".tsv":
        with source.open(encoding="utf-8") as f:
            return TopologyGraph((int(a), int(b)) for a, b in csv.reader(f, delimiter="\t"))
    marker = validate_topology_publication(source)
    ris = config.sources.ripe_ris
    original = Config.model_validate(marker["configuration"])
    if (
        marker["collector"] != ris.collector
        or marker["window_end_exclusive"] != ris.updates_start.isoformat()
        or marker["configured_days"] != ris.historical_update_days
        or original.sources.caida != config.sources.caida
    ):
        raise PipelineError("Topology baseline or cutoff mismatch")
    return TopologyGraph(
        (r["asn_low"], r["asn_high"]) for r in iter_rows(source, config.parser.batch_rows)
    )


def _validate_sources(files: dict[str, Path], hashes: dict[str, str], config: Config) -> None:
    for name in ("as_org", "radb", "cones"):
        stamp = re.search(r"(?<!\d)(20\d\d)[_-]?(\d\d)[_-]?(\d\d)(?!\d)", files[name].name)
        if (
            stamp
            and date(*map(int, stamp.groups())) >= config.sources.ripe_ris.updates_start.date()
        ):
            raise PipelineError(f"{name} snapshot must predate the window")
    if "ml_manifest" in files:
        marker = read_json(files["ml_manifest"])
        request = marker["request"]
        if (
            marker["status"] != "COMPLETE"
            or marker["sha256"] != hashes["ml_csv"]
            or request["configuration"] != config.model_dump(mode="json")
            or any(
                request["inputs"][name]["sha256"] != hashes[name]
                for name in ("topology", "topology_manifest", "evidence")
                if name in hashes
            )
        ):
            raise PipelineError("ML handoff provenance mismatch")


def _write(stage, candidates, paths, graph, cones, scorer, peers, flags):
    passed = set()
    counts = dict(
        links=len(candidates),
        paths=0,
        checked_paths=0,
        checked_links=0,
        bidi_links=sum(f["bidi"] for f in flags.values()),
        incomplete_peering_links=sum(min(d.values()) < 0 for d in peers.values()),
    )
    with ExitStack() as stack:

        def writer(name, columns):
            f = stack.enter_context((stage / name).open("x", encoding="utf-8", newline=""))
            w = csv.DictWriter(f, fieldnames=columns, extrasaction="ignore", lineterminator="\n")
            w.writeheader()
            return w

        detail = writer("ml_features_27.csv", DETAILS)
        numeric = writer("X_27.csv", FEATURES)
        checked = writer("checked_paths_27.csv", (*KEYS, *FEATURES))
        keys = ((pair, path) for pair in candidates for path in sorted(paths[pair]))
        while batch := list(islice(keys, 2048)):
            encoded = [encode(path, graph, cones) for _, path in batch]
            scores = scorer.predict(encoded)
            for (pair, path), values, score in zip(batch, encoded, scores, strict=True):
                row = candidates[pair]
                meta = paths[pair][path].metadata(path)
                topology_ok = float(row["shortest_path"]) >= 0 and all(
                    graph.contains(a) for a in pair
                )
                missing = {name: values[name] for name in ("degree_missing", "cone_missing")}
                good = (
                    topology_ok
                    and meta["in_last_six"]
                    and not any(missing.values())
                    and min(peers[pair].values()) >= 0
                )
                data = {
                    **row,
                    **meta,
                    **missing,
                    **score,
                    **peers[pair],
                    **flags[pair],
                    "topology_ok": topology_ok,
                    "passes_checks": int(good),
                }
                detail.writerow(data)
                numeric.writerow(data)
                counts["paths"] += 1
                if good:
                    checked.writerow(data)
                    counts["checked_paths"] += 1
                    passed.add(pair)
    counts["checked_links"] = len(passed)
    return counts


def export_ml_full(
    ml_csv: Path,
    evidence: Path,
    topology: Path,
    peeringdb: Path,
    as_org: Path,
    radb: Path,
    cones: Path,
    trusted_models: Path,
    output_directory: Path,
    config: Config,
) -> dict:
    if output_directory.exists():
        raise PipelineError("Full export destination exists, refusing overwrite")
    if not validate_ml_csv(ml_csv, config):
        raise PipelineError("No candidates to score")
    files = dict(
        ml_csv=ml_csv,
        evidence=evidence,
        topology=topology,
        peeringdb=peeringdb,
        as_org=as_org,
        radb=radb,
        cones=cones,
    )
    if ml_csv.with_suffix(".manifest.json").exists():
        files["ml_manifest"] = ml_csv.with_suffix(".manifest.json")
    if topology.suffix != ".tsv":
        files["topology_manifest"] = topology.with_suffix(".manifest.json")
    files.update({name: trusted_models / name for name in MODEL_FILES})
    if any(output_directory.resolve().is_relative_to(p.resolve()) for p in files.values()):
        raise PipelineError("Input and output overlap")
    hashes = {k: sha256_file(v) for k, v in files.items()}
    _validate_sources(files, hashes, config)
    with ml_csv.open(newline="", encoding="utf-8") as f:
        candidates = {(int(r["asn_low"]), int(r["asn_high"])): r for r in csv.DictReader(f)}
    pairs = set(candidates)
    paths, bgp = group_paths(evidence, candidates, config)
    graph = _graph(topology, config)
    if not graph.node_count or any(b in graph.neighbors(a) for a, b in pairs):
        raise PipelineError("Empty graph or candidate already in the baseline")
    cutoff = config.sources.ripe_ris.updates_start
    lookup = read_cones(cones, cutoff)
    scorer = PathScorer(trusted_models, cutoff)
    peers = peering_features(graph, pairs, load_attributes(peeringdb, as_org, cutoff))
    policies = registered_directions(radb, pairs)
    flags = {p: evidence_flags(p, bgp, policies) for p in pairs}
    output_directory.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output_directory.parent, prefix=".full-") as tmp:
        stage = Path(tmp) / "result"
        stage.mkdir()
        counts = _write(stage, candidates, paths, graph, lookup, scorer, peers, flags)
        if any(sha256_file(files[k]) != v for k, v in hashes.items()):
            raise PipelineError("Input changed during export")
        result = dict(
            status="COMPLETE",
            version="ml-full-v1",
            columns=list(FEATURES),
            counts=counts,
            configuration=config.model_dump(mode="json"),
            inputs={k: dict(name=files[k].name, sha256=v) for k, v in hashes.items()},
            outputs={p.name: sha256_file(p) for p in stage.glob("*.csv")},
        )
        write_json(stage / "manifest.json", result)
        stage.rename(output_directory)
    return result
