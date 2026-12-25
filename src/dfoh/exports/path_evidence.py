"""Join distinct directed AS paths to the candidate handoff and reconcile counts."""

import csv
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path

from dfoh.config import Config
from dfoh.exceptions import PipelineError
from dfoh.features.bidirectionality import Pair
from dfoh.preprocessing.aspath import normalize_as_path
from dfoh.preprocessing.schemas import CANDIDATE_PATHS, iter_rows, validate_parquet


@dataclass
class Support:
    hop: int
    first: datetime
    last: datetime
    count: int

    def metadata(self, path: tuple[int, ...]) -> dict:
        return dict(
            as_path=" ".join(map(str, path)),
            hop_index=self.hop,
            first_seen_utc=self.first.isoformat(),
            last_seen_utc=self.last.isoformat(),
            path_observation_count=self.count,
            origin_adjacent=self.hop == len(path) - 2,
            in_last_six=self.hop >= len(path) - 7,
        )


def _observations(source: Path, config: Config):
    if source.suffix == ".csv":
        with source.open(newline="", encoding="utf-8-sig") as f:
            for row in csv.DictReader(f):
                yield (
                    (int(row["asn_low"]), int(row["asn_high"])),
                    row["candidate_id"],
                    tuple(map(int, row["as_path"].split())),
                    int(row["hop_index"]),
                    datetime.fromisoformat(row["first_seen_utc"]),
                    datetime.fromisoformat(row["last_seen_utc"]),
                    int(row["path_observation_count"]),
                    row["origin_adjacent"],
                    row["in_last_six"],
                )
        return
    validate_parquet(source, CANDIDATE_PATHS, config.parser.batch_rows)
    for r in iter_rows(source, config.parser.batch_rows):
        if (
            r["pipeline_run_id"] != config.run.run_id
            or r["detection_date"] != config.run.detection_date
            or r["collector"] != config.sources.ripe_ris.collector
            or not r["as_path"]
            or r["as_path"][-1] != r["origin_asn"]
        ):
            raise PipelineError("Path run, collector or origin mismatch")
        yield (
            (r["asn_low"], r["asn_high"]),
            None,
            tuple(r["as_path"]),
            r["candidate_hop"],
            r["event_time"],
            r["event_time"],
            1,
            str(r["candidate_at_origin"]),
            None,
        )


def group_paths(source: Path, candidates: dict[Pair, dict], config: Config):
    ris = config.sources.ripe_ris
    grouped: dict[Pair, dict[tuple[int, ...], Support]] = defaultdict(dict)
    directions: set[Pair] = set()
    for pair, key, path, hop, first, last, count, adjacent, recent in _observations(source, config):
        if pair not in candidates or (key is not None and key != candidates[pair]["candidate_id"]):
            raise PipelineError("Evidence candidate mismatch")
        if (
            first.utcoffset() != timedelta(0)
            or last.utcoffset() != timedelta(0)
            or not ris.updates_start <= first <= last < ris.updates_end
            or count < 1
        ):
            raise PipelineError("Invalid path time or count")
        if (
            not 0 <= hop < len(path) - 1
            or tuple(sorted(path[hop : hop + 2])) != pair
            or adjacent != str(hop == len(path) - 2)
            or (recent is not None and recent != str(hop >= len(path) - 7))
            or normalize_as_path(" ".join(map(str, path)), config.filters).normalized_path != path
        ):
            raise PipelineError("Invalid normalized path or candidate hop")
        directions.add((path[hop], path[hop + 1]))
        previous = grouped[pair].get(path)
        if previous is None:
            grouped[pair][path] = Support(hop, first, last, count)
        elif key is not None or previous.hop != hop:
            raise PipelineError("Duplicate or ambiguous path aggregate")
        else:
            previous.count += count
            previous.first = min(previous.first, first)
            previous.last = max(previous.last, last)
    for pair, row in candidates.items():
        paths = grouped[pair]
        if (
            not paths
            or sum(p.count for p in paths.values()) != int(row["observation_count"])
            or sum(p.count for k, p in paths.items() if p.hop == len(k) - 2)
            != int(row["origin_adjacent_count"])
            or min(p.first for p in paths.values()) != datetime.fromisoformat(row["first_seen"])
            or max(p.last for p in paths.values()) != datetime.fromisoformat(row["last_seen"])
        ):
            raise PipelineError(f"Evidence totals or timestamps mismatch for {pair}")
    return grouped, directions
