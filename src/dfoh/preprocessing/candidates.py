"""Disk-spillable undirected baseline anti-join and candidate evidence."""

import logging
import shutil
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from dfoh.config import Config
from dfoh.exceptions import PipelineError
from dfoh.ingestion.manifest import read_json, sha256_file, write_json
from dfoh.ingestion.rib_compact import EDGE
from dfoh.preprocessing.schemas import (
    CANDIDATE_PATHS,
    CANDIDATES,
    atomic_writer,
    dataset_files,
    schema,
    validate_parquet,
)

DISK_RESERVE = 8 * 1024**3
SPILL_LIMIT = 4 * 1024**3
LOG = logging.getLogger(__name__)
KNOWN_TOPOLOGY = schema(
    "asn_low:u32 asn_high:u32 known_in_caida:b known_in_rib:b "
    "rib_observation_count:u64 rib_seen_low_to_high:b rib_seen_high_to_low:b "
    "rib_unique_peer_count:u64 rib_origin_adjacent_count:u64"
)


def validate_rib_topology(edges: Path, manifest_path: Path) -> dict:
    """Trust only the completed manifest's exact file, schema, rows and bytes."""
    manifest = read_json(manifest_path)
    publication = read_json(manifest_path.parent / "_compact.json")
    entry = manifest.get("outputs", {}).get("edges", {})
    if (manifest.get("status") != "COMPLETE" or publication.get("status") != "COMPLETE"
            or publication.get("outputs") != manifest.get("outputs")
            or not manifest.get("source_sha256") or not manifest.get("config_schema_fingerprint")
            or publication.get("source_sha256") != manifest["source_sha256"]
            or publication.get("config_schema_fingerprint") != manifest["config_schema_fingerprint"]
            or not entry.get("path")
            or (manifest_path.parent / entry["path"]).resolve() != edges.resolve()
            or edges.resolve().parent != manifest_path.parent.resolve()):
        raise PipelineError("Incomplete or inconsistent compact RIB topology manifest")
    try:
        valid = (edges.stat().st_size == entry["size_bytes"]
                 and sha256_file(edges) == entry["sha256"]
                 and validate_parquet(edges, EDGE) == entry["rows"])
    except Exception as exc:
        raise PipelineError("Invalid compact RIB topology file") from exc
    if not valid:
        raise PipelineError("Compact RIB topology checksum/size/row mismatch")
    return manifest


def require_disk(path: Path, allowance: int = 0) -> None:
    """Fail before allocating space earmarked for the safety reserve."""
    if shutil.disk_usage(path).free < DISK_RESERVE + allowance:
        raise PipelineError("Candidate detection requires an 8 GiB free-disk reserve plus working space")


def parquet_input(path: Path) -> str:
    """Explicit manifest-listed files, never a recursive directory scan."""
    return "[" + ",".join(sql_literal(part) for part in dataset_files(path)) + "]"


@contextmanager
def candidate_connection(parent: Path, inputs: list[Path]) -> Iterator[duckdb.DuckDBPyConnection]:
    """Single-threaded spill with conservative output headroom and scoped cleanup."""
    parent.mkdir(parents=True, exist_ok=True)
    require_disk(parent)
    # Evidence can repeat the complete path at every hop. Charge each edge the
    # largest route plus generous encoding overhead, rather than compressed bytes.
    route_size = 0.0
    for part in dataset_files(inputs[2]):
        with pq.ParquetFile(part) as parquet:
            for i in range(parquet.metadata.num_row_groups):
                group = parquet.metadata.row_group(i)
                route_size = max(route_size, group.total_byte_size / max(group.num_rows, 1))
    edge_rows = sum(pq.ParquetFile(part).metadata.num_rows for part in dataset_files(inputs[1]))
    output_allowance = int(edge_rows * (route_size + 4096) * 2) + 64 * 1024**2
    require_disk(parent, SPILL_LIMIT + output_allowance)
    with tempfile.TemporaryDirectory(prefix=".duckdb-spill-", dir=parent) as temporary:
        with duckdb.connect() as connection:
            connection.execute("SET memory_limit='512MB'")
            connection.execute("SET threads=1")
            connection.execute(f"SET temp_directory={sql_literal(temporary)}")
            try:
                connection.execute("SET max_temp_directory_size='4GB'")
            except duckdb.Error:
                # Older DuckDB cannot enforce a spill quota. Fail closed on spill
                # (in-memory queries still work), and check disk at every export batch.
                connection.execute("SET temp_directory=''")
                LOG.warning("DuckDB spill quota unsupported; spilling disabled; free-disk checks enabled")
            yield connection


def sql_literal(value: object) -> str:
    """Escape SQL values used for local file paths and provenance constants."""
    return "'" + str(value).replace("'", "''") + "'"


def export_query(
    connection: duckdb.DuckDBPyConnection,
    query: str,
    path: Path,
    expected: pa.Schema,
    batch_rows: int,
) -> int:
    """Fetch Arrow batches and atomically publish an exact typed table."""
    count = 0
    reader = connection.sql(query).to_arrow_reader(batch_rows)
    assert reader is not None
    with atomic_writer(path, expected, batch_rows) as writer:
        for batch in reader:
            require_disk(path.parent, batch.nbytes * 2)
            table = pa.Table.from_batches([batch]).cast(expected)
            writer.write_table(table, row_group_size=batch_rows)
            count += table.num_rows
    return count


def detect_candidates(
    baseline: Path, observed: Path, routes: Path, candidates: Path, evidence: Path, config: Config,
    *, rib_edges: Path | None = None, rib_manifest: Path | None = None,
    topology: Path | None = None,
) -> dict:
    """Aggregate new-link candidates, never inferred hijack labels.

    origin_adjacent_only filters evidence before aggregation. Null peers do not
    contribute to unique_peer_count. Repeated observations remain counted.
    """
    cfg = config.candidate_detection
    integrated = rib_edges is not None
    if integrated and (rib_manifest is None or topology is None):
        raise PipelineError("RIB integration requires manifest and topology handoff path")
    if not integrated and (rib_manifest is not None or topology is not None):
        raise PipelineError("RIB manifest/topology requires compact RIB edges")
    rib_identity = validate_rib_topology(rib_edges, rib_manifest) if rib_edges and rib_manifest else None
    if candidates.parent.resolve() != evidence.parent.resolve():
        raise PipelineError("Candidate and evidence outputs must share a filesystem directory")
    if topology is not None:
        if topology.parent.resolve() != candidates.parent.resolve():
            raise PipelineError("Topology handoff must share candidate output directory")
        inputs = {p.resolve() for p in [baseline, observed, routes, rib_edges, rib_manifest] if p}
        outputs = [p.resolve() for p in [candidates, evidence, topology]]
        if len(set(outputs)) != 3 or any(p in inputs for p in outputs):
            raise PipelineError("Topology/candidate outputs must be distinct from inputs and each other")
    with candidate_connection(candidates.parent, [baseline, observed, routes]) as connection:
        connection.execute(
            f"CREATE VIEW baseline AS SELECT * FROM read_parquet({parquet_input(baseline)})"
        )
        connection.execute(
            f"CREATE VIEW observed AS SELECT * FROM read_parquet({parquet_input(observed)})"
        )
        connection.execute(
            f"CREATE VIEW routes AS SELECT * FROM read_parquet({parquet_input(routes)})"
        )
        known = "baseline"
        if integrated:
            # Detailed schemas do not carry record_type. Enforce archive source names,
            # detection interval, and observation linkage rather than accepting mixed RIBs.
            for relation in ("routes", "observed"):
                bad = connection.execute(rf"""SELECT count(*) FROM {relation}
                    WHERE source_file IS NULL OR NOT regexp_full_match(source_file, 'updates\.[0-9]{{8}}\.[0-9]{{4}}\.gz')
                    OR event_time < CAST(? AS TIMESTAMPTZ) OR event_time >= CAST(? AS TIMESTAMPTZ)""",
                    [config.sources.ripe_ris.updates_start.isoformat(),
                     config.sources.ripe_ris.updates_end.isoformat()]).fetchone()
                if bad and bad[0]:
                    raise PipelineError("Integrated candidates require update-only routes and edge occurrences")
            connection.execute(f"CREATE VIEW rib AS SELECT * FROM read_parquet({sql_literal(rib_edges)})")
            bad = connection.execute("""SELECT count(*) FROM (
                SELECT asn_low, asn_high FROM rib GROUP BY ALL HAVING count(*) > 1
                UNION ALL SELECT asn_low, asn_high FROM rib
                WHERE asn_low >= asn_high OR observation_count=0 OR unique_peer_count=0
                   OR origin_adjacent_count>observation_count
                   OR NOT (seen_low_to_high OR seen_high_to_low))""").fetchone()
            if bad and bad[0]:
                raise PipelineError("Invalid or duplicate compact RIB topology keys/counts")
            missing = connection.execute("""SELECT count(*) FROM observed e WHERE NOT EXISTS (
                SELECT 1 FROM routes r WHERE r.observation_id=e.observation_id
                AND r.source_file=e.source_file AND r.path_sequence_id=e.path_sequence_id
                AND r.as_path IS NOT NULL AND r.message_type='announcement')""").fetchone()
            if missing and missing[0]:
                raise PipelineError("Update edge evidence has no matching detailed update route")
            connection.execute("""CREATE TEMP TABLE known_topology AS
                WITH caida AS (SELECT DISTINCT asn_low,asn_high FROM baseline)
                SELECT coalesce(c.asn_low,r.asn_low) asn_low,
                       coalesce(c.asn_high,r.asn_high) asn_high,
                       c.asn_low IS NOT NULL known_in_caida, r.asn_low IS NOT NULL known_in_rib,
                       coalesce(r.observation_count,0)::UBIGINT rib_observation_count,
                       coalesce(r.seen_low_to_high,false) rib_seen_low_to_high,
                       coalesce(r.seen_high_to_low,false) rib_seen_high_to_low,
                       coalesce(r.unique_peer_count,0)::UBIGINT rib_unique_peer_count,
                       coalesce(r.origin_adjacent_count,0)::UBIGINT rib_origin_adjacent_count
                FROM caida c FULL OUTER JOIN rib r USING(asn_low,asn_high)""")
            known = "known_topology"
        condition = "AND e.is_origin_adjacent" if cfg.origin_adjacent_only else ""
        connection.execute(f"""CREATE TEMP TABLE unseen AS SELECT e.* FROM observed e
            ANTI JOIN {known} b USING(asn_low, asn_high) WHERE true {condition}""")
        connection.execute(f"""CREATE TEMP TABLE aggregated AS SELECT
            asn_low, asn_high, min(event_time) first_seen, max(event_time) last_seen,
            count(*) observation_count, count(DISTINCT prefix) unique_prefix_count,
            count(DISTINCT origin_asn) unique_origin_count, count(DISTINCT peer_asn) unique_peer_count,
            count(DISTINCT path_sequence_id) unique_path_count,
            count(DISTINCT observation_id) unique_observation_count,
            count(*) FILTER (WHERE is_origin_adjacent) origin_adjacent_count,
            bool_or(left_asn=asn_low) seen_low_to_high, bool_or(left_asn=asn_high) seen_high_to_low
            FROM unseen GROUP BY asn_low, asn_high
            HAVING count(*) >= {cfg.min_observations}
            AND count(DISTINCT path_sequence_id) >= {cfg.min_unique_paths}
            AND count(DISTINCT peer_asn) >= {cfg.min_unique_peers}""")
        day = sql_literal(config.run.detection_date)
        run_id = sql_literal(config.run.run_id)
        query = f"""SELECT CAST({day} AS DATE) detection_date, *,
            seen_low_to_high AND seen_high_to_low is_bidirectional,
            CAST({sql_literal(config.sources.caida.snapshot_date)} AS DATE) baseline_snapshot,
            'CAIDA serial-1 inferred topology' baseline_source,
            {sql_literal(config.sources.caida.relationships_file)} baseline_file,
            {run_id} pipeline_run_id FROM aggregated ORDER BY asn_low, asn_high"""
        count = export_query(connection, query, candidates, CANDIDATES, config.parser.batch_rows)
        # One route per observation prevents a duplicate-event Cartesian join.
        query = f"""WITH path_lookup AS (SELECT observation_id, any_value(as_path) as_path FROM routes
            WHERE observation_id IS NOT NULL GROUP BY observation_id)
            SELECT CAST({day} AS DATE) detection_date, e.asn_low, e.asn_high, e.path_id,
            e.observation_id, e.path_sequence_id,
            e.event_time, e.collector, e.peer_asn, e.prefix, e.origin_asn, r.as_path,
            e.hop_index candidate_hop, e.is_origin_adjacent candidate_at_origin,
            e.source_file, {run_id} pipeline_run_id FROM unseen e
            JOIN aggregated c USING(asn_low, asn_high) JOIN path_lookup r USING(observation_id)
            ORDER BY e.asn_low, e.asn_high, e.event_time, e.path_id, e.hop_index, e.source_file"""
        paths = export_query(connection, query, evidence, CANDIDATE_PATHS, config.parser.batch_rows)
        summary = connection.execute(
            "SELECT count(*) FILTER (WHERE origin_adjacent_count>0), count(*) FILTER (WHERE seen_low_to_high AND seen_high_to_low) FROM aggregated"
        ).fetchone()
        assert summary is not None
        origin_count, bidirectional = summary
        if topology is not None:
            # DuckDB 2 requires exhausting execute() before opening a relation reader.
            connection.fetchall()
            export_query(connection, "SELECT * FROM known_topology ORDER BY asn_low,asn_high",
                         topology, KNOWN_TOPOLOGY, config.parser.batch_rows)
            write_json(topology.with_suffix(".manifest.json"), {
                "source_run_id": config.run.run_id,
                "baseline_sha256": sha256_file(baseline),
                "compact_rib_manifest": str(rib_manifest.resolve()) if rib_manifest else None,
                "compact_rib_identity": rib_identity,
                "update_routes_sha256": sha256_file(routes),
                "update_edges_sha256": sha256_file(observed),
                "topology_sha256": sha256_file(topology),
                "candidate_sha256": sha256_file(candidates),
                "evidence_sha256": sha256_file(evidence),
            })
    return {
        "candidate_edge_count": count,
        "candidate_path_count": paths,
        "origin_adjacent_candidate_count": origin_count,
        "bidirectional_candidate_count": bidirectional,
    }
