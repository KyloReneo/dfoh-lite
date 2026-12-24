"""Directed observations alongside normalized undirected edge identities."""

from collections.abc import Iterator
from pathlib import Path

from dfoh.preprocessing.schemas import EDGES, iter_rows, write_rows


def extract_path_edges(route: dict) -> Iterator[dict]:
    """Keep each occurrence and mark only the final adjacency as origin-adjacent."""
    if route["message_type"] != "announcement" or not route.get("as_path"):
        return
    path = route["as_path"]
    for index, (left, right) in enumerate(zip(path, path[1:], strict=False)):
        if left == right:
            continue  # Prepends retained by configuration are never topology self-links.
        yield {
            key: route[key]
            for key in [
                "event_time",
                "event_date",
                "collector",
                "peer_asn",
                "prefix",
                "origin_asn",
                "path_id",
                "observation_id",
                "path_sequence_id",
                "source_file",
            ]
        } | dict(
            hop_index=index,
            left_asn=left,
            right_asn=right,
            asn_low=min(left, right),
            asn_high=max(left, right),
            direction_key=f"{left}>{right}",
            is_origin_adjacent=index == len(path) - 2,
        )


def build_edges(routes: Path, destination: Path, batch_rows: int = 100000) -> int:
    """Stream all accepted announcements; withdrawals cannot emit edges."""
    return write_rows(
        destination,
        (edge for route in iter_rows(routes, batch_rows) for edge in extract_path_edges(route)),
        EDGES,
        batch_rows,
    )
