"""Local-only parser acceptance counts without baseline/download requirements.

The reported counts describe one decoded file only. They are not a substitute
for a full pipeline run: no CAIDA baseline is loaded and no candidates are
produced here.
"""

import time
from itertools import islice
from pathlib import Path
from tempfile import TemporaryDirectory

from dfoh.config import Config
from dfoh.exceptions import PipelineError
from dfoh.ingestion.manifest import sha256_file
from dfoh.ingestion.mrt_parser import MRTParser
from dfoh.preprocessing.edges import build_edges
from dfoh.preprocessing.routes import preprocess_routes
from dfoh.preprocessing.schemas import MRT, write_rows

COUNT_KEYS = (
    "records",
    "announcements",
    "withdrawals",
    "accepted_paths",
    "rejected_paths",
    "rejection_counts_by_reason",
    "observed_edges",
)


def inspect_mrt(source: Path, record_type: str, config: Config, max_records: int = 0) -> dict:
    """Decode a local file and count through real normalization; never download.

    records means BGPKIT per-prefix Elems, not MRT binary envelopes. A limit is
    explicitly a partial inspection, not evidence of complete-file decoding.
    """
    if record_type not in {"rib", "update"} or max_records < 0:
        raise PipelineError("record_type must be rib/update and max_records must be >= 0")
    if not source.is_file():
        raise PipelineError(f"Local MRT file missing: {source}; download it explicitly first")
    started = time.monotonic()
    parser = MRTParser(config.parser)
    checksum = sha256_file(source)
    with TemporaryDirectory(prefix="dfoh-inspect-") as directory:
        root = Path(directory)
        records = parser.records(source, config.sources.ripe_ris.collector, record_type)
        try:
            selected = islice(records, max_records) if max_records else records
            count = write_rows(
                root / "mrt.parquet",
                (record.model_dump() | {"source_sha256": checksum} for record in selected),
                MRT, config.parser.batch_rows,
            )
        finally:
            records.close()
        metrics = preprocess_routes(
            root / "mrt.parquet", root / "routes.parquet", root / "rejected.parquet", config
        )
        edges = build_edges(root / "routes.parquet", root / "edges.parquet", config.parser.batch_rows)
        elapsed = time.monotonic() - started
        counts = {
            "records": count,
            "announcements": metrics.get("announcements", 0),
            "withdrawals": metrics.get("withdrawals", 0),
            "accepted_paths": metrics.get("accepted_paths", 0),
            "rejected_paths": metrics.get("rejected_paths", 0),
            "rejection_counts_by_reason": metrics.get("rejection_counts_by_reason", {}),
            "observed_edges": edges,
        }
        result = {
            "source_file": str(source.resolve()),
            "source_sha256": checksum,
            "parser_backend": parser.backend,
            "record_type": record_type,
            "counts": counts,
            "record_unit": "per-prefix parser elements, not MRT envelopes",
            "limited": bool(max_records),
            "max_records": max_records,
            "benchmark": {
                "duration_seconds": elapsed, "source_bytes": source.stat().st_size,
                "output_bytes": sum(p.stat().st_size for p in root.glob("*.parquet")),
                "rows_per_second": count / elapsed if elapsed else None,
                "row_basis": "parser elements / total inspection wall time",
            },
        }
        result.update(counts)
        result.update(metrics)
        return result
