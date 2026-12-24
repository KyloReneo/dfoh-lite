"""IPv4 route normalization and canonical, reproducible path identifiers."""

import hashlib
import ipaddress
import json
from collections import Counter
from collections.abc import Callable, Iterable
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pyarrow as pa

from dfoh.config import Config
from dfoh.monitoring import observe
from dfoh.preprocessing.aspath import normalize_as_path
from dfoh.preprocessing.schemas import REJECTED, ROUTES, dataset_writer, iter_rows


def observation_identifier(
    collector: str, peer_asn: int | None, prefix: str, event_time: datetime, path: tuple[int, ...]
) -> str:
    """SHA-256 of UTF-8 compact JSON [collector,peer,prefix,UTC ISO-us Z,path]."""
    timestamp = event_time.astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")
    canonical = json.dumps(
        [collector, peer_asn, str(ipaddress.ip_network(prefix, strict=False)), timestamp, list(path)],
        separators=(",", ":"),
        ensure_ascii=True,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


# Temporary compatibility alias: path_id has always identified an observation.
path_identifier = observation_identifier


def path_sequence_identifier(path: tuple[int, ...]) -> str:
    """Hash compact UTF-8 JSON of an already-normalized ASN sequence only."""
    canonical = json.dumps(list(path), separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def preprocess_routes(
    source: Path | Iterable[dict], clean: Path, rejected: Path, config: Config,
    *, writer_factory: Callable = dataset_writer,
    update_time_bounds: tuple[datetime, datetime] | None = None,
) -> dict:
    """Stream records into accepted routes and auditable rejected paths."""
    if update_time_bounds is not None:
        lower, upper = update_time_bounds
        if (lower.utcoffset() != timedelta(0) or upper.utcoffset() != timedelta(0)
                or lower >= upper):
            raise ValueError("Update bounds must be ordered timezone-aware UTC timestamps")
    counters: Counter = Counter()
    reasons: Counter = Counter()
    buffers: dict[str, list[dict]] = {"clean": [], "rejected": []}
    batch_rows = config.parser.batch_rows
    with (
        writer_factory(clean, ROUTES, batch_rows) as route_writer,
        writer_factory(rejected, REJECTED, batch_rows) as reject_writer,
    ):
        writers = {"clean": (route_writer, ROUTES), "rejected": (reject_writer, REJECTED)}

        def add(kind: str, row: dict) -> None:
            buffers[kind].append(row)
            if len(buffers[kind]) >= batch_rows:
                observe(processed_elements=counters["total_mrt_records"],
                        accepted=counters["accepted_paths"], rejected=counters["rejected_paths"],
                        ipv4_records=(counters["total_mrt_records"]
                                      - counters["invalid_prefix_records"]
                                      - counters["filtered_ipv6_records"]),
                        filtered_ipv6_records=counters["filtered_ipv6_records"],
                        rejection_counts_by_reason=dict(reasons))
                writer, expected = writers[kind]
                writer.write_table(
                    pa.Table.from_pylist(buffers[kind], schema=expected),
                    row_group_size=min(batch_rows, config.storage.parquet_row_group_size),
                )
                buffers[kind].clear()

        records = iter_rows(source, batch_rows) if isinstance(source, Path) else source
        for record in records:
            counters["total_mrt_records"] += 1
            if counters["total_mrt_records"] % batch_rows == 0:
                observe(processed_elements=counters["total_mrt_records"],
                        accepted=counters["accepted_paths"], rejected=counters["rejected_paths"],
                        source_file=record["source_file"],
                        ipv4_records=(counters["total_mrt_records"]
                                      - counters["invalid_prefix_records"]
                                      - counters["filtered_ipv6_records"]),
                        filtered_ipv6_records=counters["filtered_ipv6_records"],
                        rejection_counts_by_reason=dict(reasons))
            counters[record["record_type"] + "_records"] += 1
            counters[
                "announcements" if record["message_type"] == "announcement" else "withdrawals"
            ] += 1
            try:
                network = ipaddress.ip_network(record["prefix"], strict=False)
            except ValueError:
                counters["invalid_prefix_records"] += 1
                continue
            if network.version != 4:
                counters["filtered_ipv6_records"] += 1
                continue
            timestamp = record["event_time"]
            # RIB entry times may precede the snapshot: preserve them, but enforce update bounds.
            ris = config.sources.ripe_ris
            if (update_time_bounds is not None and record["record_type"] == "update"
                    and timestamp.utcoffset() != timedelta(0)):
                raise ValueError("Explicit Update bounds require timezone-aware UTC events")
            lower, upper = update_time_bounds or (ris.updates_start, ris.updates_end)
            if (
                record["record_type"] == "update"
                and not lower <= timestamp < upper
            ):
                counters["out_of_interval_records"] += 1
                continue
            announcement = record["message_type"] == "announcement"
            if (announcement and not config.filters.keep_announcements) or (
                not announcement and not config.filters.keep_withdrawals
            ):
                continue
            prefix = str(network)
            result = (
                normalize_as_path(record["as_path_raw"], config.filters) if announcement else None
            )
            if result is not None and not result.accepted:
                counters["rejected_paths"] += 1
                reasons[str(result.drop_reason)] += 1
                add(
                    "rejected",
                    {
                        key: record[key]
                        for key in [
                            "event_time",
                            "collector",
                            "peer_asn",
                            "prefix",
                            "as_path_raw",
                            "source_file",
                        ]
                    }
                    | {"drop_reason": str(result.drop_reason)},
                )
                continue
            path = result.normalized_path if result else None
            observation_id = (
                observation_identifier(record["collector"], record["peer_asn"], prefix, timestamp, path)
                if path else None
            )
            if result:
                counters["accepted_paths"] += 1
            add(
                "clean",
                dict(
                    event_time=timestamp,
                    event_date=timestamp.date(),
                    collector=record["collector"],
                    peer_asn=record["peer_asn"],
                    peer_ip=record["peer_ip"],
                    prefix=prefix,
                    prefix_length=network.prefixlen,
                    address_family="ipv4",
                    message_type=record["message_type"],
                    as_path=list(path) if path else None,
                    origin_asn=result.origin_asn if result else None,
                    path_length=len(path) if path else None,
                    next_hop=record["next_hop"],
                    path_id=observation_id,
                    observation_id=observation_id,
                    path_sequence_id=path_sequence_identifier(path) if path else None,
                    source_file=record["source_file"],
                    source_sha256=record["source_sha256"],
                    normalization_flags=json.dumps(
                        sorted(result.flags) if result else [], separators=(",", ":")
                    ),
                ),
            )
        observe(processed_elements=counters["total_mrt_records"],
                accepted=counters["accepted_paths"], rejected=counters["rejected_paths"],
                ipv4_records=(counters["total_mrt_records"]
                              - counters["invalid_prefix_records"]
                              - counters["filtered_ipv6_records"]),
                filtered_ipv6_records=counters["filtered_ipv6_records"],
                rejection_counts_by_reason=dict(reasons))
        for kind, buffer in buffers.items():
            if buffer:
                writer, expected = writers[kind]
                writer.write_table(
                    pa.Table.from_pylist(buffer, schema=expected),
                    row_group_size=min(batch_rows, config.storage.parquet_row_group_size),
                )
    observe(processed_elements=counters["total_mrt_records"],
            accepted=counters["accepted_paths"], rejected=counters["rejected_paths"],
            ipv4_records=(counters["total_mrt_records"]
                          - counters["invalid_prefix_records"]
                          - counters["filtered_ipv6_records"]),
            filtered_ipv6_records=counters["filtered_ipv6_records"],
            rejection_counts_by_reason=dict(reasons))
    return dict(counters) | {"rejection_counts_by_reason": dict(reasons)}
