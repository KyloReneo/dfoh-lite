"""Candidate-only two-pass execution over existing detailed update datasets."""

import math
import shutil
from contextlib import suppress
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from dfoh.config import Config, metadata_matches
from dfoh.exceptions import PipelineError
from dfoh.ingestion.manifest import read_json, sha256_file, write_json
from dfoh.monitoring import observe
from dfoh.preprocessing.candidates import (
    DISK_RESERVE,
    KNOWN_TOPOLOGY,
    parquet_input,
    require_disk,
    sql_literal,
    validate_rib_topology,
)
from dfoh.preprocessing.schemas import (
    CANDIDATE_PATHS,
    CANDIDATES,
    PartitionWriter,
    atomic_writer,
    dataset_files,
    schema,
    validate_parquet,
)

KEYS = schema("asn_low:u32 asn_high:u32")


def disk_plan(observed: Path, routes: Path) -> dict:
    """Estimates are not safety guarantees; output checks and spill quota enforce reserve."""
    edge_files, route_files = dataset_files(observed), dataset_files(routes)
    edge_bytes = sum(p.stat().st_size for p in edge_files)
    route_bytes = sum(p.stat().st_size for p in route_files)
    edge_rows = sum(pq.ParquetFile(p).metadata.num_rows for p in edge_files)
    ratio = edge_rows / 585381
    estimated = math.ceil((7473 + 66952) * ratio)
    # At most one input-sized scan batch plus two candidate-output generations.
    part_headroom = max(16 * 1024**2, max(p.stat().st_size for p in edge_files + route_files) * 4)
    working = max(64 * 1024**2, estimated * 4 + part_headroom)
    return dict(edge_input_bytes=edge_bytes, route_input_bytes=route_bytes, edge_rows=edge_rows,
                projected_candidate_rows=66 * ratio, projected_evidence_rows=720 * ratio,
                projected_output_bytes=estimated, working_headroom_bytes=working,
                required_free_bytes=DISK_RESERVE + working, spill_cap_bytes=4_000_000_000,
                formula="8GiB + max(64MiB, 4*scaled_one_update_output_bytes + max(16MiB,4*largest_input_part_bytes))")


def run_two_pass(baseline: Path, rib: Path, rib_manifest: Path, observed: Path, routes: Path,
                 output: Path, config: Config, *, dry_run: bool = False) -> dict:
    plan = disk_plan(observed, routes)
    if dry_run:
        return plan
    identity: dict = {str(p.resolve()): sha256_file(p) for p in (baseline, rib, rib_manifest, observed, routes)}
    identity["config"] = config.model_dump(mode="json")
    marker = output / "candidate_manifest.json"
    stage = output / ".candidate-stage"
    if marker.exists():
        raise PipelineError("Already published; refusing another candidate run")
    output.mkdir(parents=True, exist_ok=True)
    require_disk(output, plan["working_headroom_bytes"])
    old = read_json(stage / "checkpoint.json")
    if old and not metadata_matches(old["identity"], identity):
        raise PipelineError("Candidate resume fingerprint changed")
    state = old or dict(identity=identity, completed_parts={}, status="RUNNING")
    stage.mkdir(exist_ok=True)
    spill = stage / "spill"
    spill.mkdir(exist_ok=True)
    rib_identity = validate_rib_topology(rib, rib_manifest)
    quota = min(4_000_000_000, shutil.disk_usage(output).free - DISK_RESERVE - plan["working_headroom_bytes"])
    peak_temp = peak_spill = 0

    def sample() -> None:
        nonlocal peak_temp, peak_spill
        peak_temp = max(peak_temp, sum(p.stat().st_size for p in stage.rglob("*") if p.is_file()))
        peak_spill = max(peak_spill, sum(p.stat().st_size for p in spill.rglob("*") if p.is_file()))
        profile = stage / "profile.json"
        if profile.exists():
            with suppress(ValueError, OSError):
                peak_spill = max(peak_spill, read_json(profile).get("system_peak_temp_dir_size", 0))

    def export(connection: duckdb.DuckDBPyConnection, sql: str, path: Path, expected: pa.Schema) -> int:
        require_disk(output, 16 * 1024**2)
        reader = connection.sql(sql).to_arrow_reader(config.parser.batch_rows)
        assert reader is not None
        count = 0
        with atomic_writer(path, expected, config.parser.batch_rows) as writer:
            for batch in reader:
                require_disk(output, max(16 * 1024**2, batch.nbytes * 4))
                writer.write_table(pa.Table.from_batches([batch]).cast(expected))
                count += batch.num_rows
                sample()
        return count

    try:
        with duckdb.connect(config={"memory_limit": "512MB", "threads": "1",
                                   "max_temp_directory_size": str(max(0, quota)) + "B",
                                   "temp_directory": str(spill.resolve())}) as c:
            c.execute("PRAGMA enable_profiling='json'")
            profile = stage / "profile.json"
            c.execute("SET profiling_output=?", [str(profile.resolve())])
            for name, path in (("base", baseline), ("rib", rib), ("updates", observed), ("routes", routes)):
                c.execute(f"CREATE VIEW {name} AS SELECT * FROM read_parquet({parquet_input(path)})")
            for name in ("updates", "routes"):
                bad = c.execute(rf"""SELECT count(*) FROM {name} WHERE
                    NOT regexp_full_match(source_file,'updates\.[0-9]{{8}}\.[0-9]{{4}}\.gz')
                    OR event_time < CAST(? AS TIMESTAMPTZ) OR event_time >= CAST(? AS TIMESTAMPTZ)""",
                    [config.sources.ripe_ris.updates_start.isoformat(), config.sources.ripe_ris.updates_end.isoformat()]).fetchall()[0][0]
                if bad:
                    raise PipelineError("Two-pass inputs must be update-only and within interval")
            c.execute("""CREATE VIEW known AS WITH b AS (SELECT DISTINCT asn_low,asn_high FROM base)
                SELECT coalesce(b.asn_low,r.asn_low) asn_low,coalesce(b.asn_high,r.asn_high) asn_high,
                b.asn_low IS NOT NULL known_in_caida,r.asn_low IS NOT NULL known_in_rib,
                coalesce(r.observation_count,0)::UBIGINT rib_observation_count,
                coalesce(r.seen_low_to_high,false) rib_seen_low_to_high,
                coalesce(r.seen_high_to_low,false) rib_seen_high_to_low,
                coalesce(r.unique_peer_count,0)::UBIGINT rib_unique_peer_count,
                coalesce(r.origin_adjacent_count,0)::UBIGINT rib_origin_adjacent_count
                FROM b FULL JOIN rib r USING(asn_low,asn_high)""")
            invalid_rib = c.execute("""SELECT count(*) FROM (
                SELECT asn_low,asn_high FROM rib GROUP BY ALL HAVING count(*)>1
                UNION ALL SELECT asn_low,asn_high FROM rib WHERE asn_low>=asn_high
                OR observation_count=0 OR unique_peer_count=0 OR origin_adjacent_count>observation_count
                OR NOT(seen_low_to_high OR seen_high_to_low))""").fetchall()[0][0]
            if invalid_rib:
                raise PipelineError("Invalid compact RIB keys/counts")
            condition = "WHERE is_origin_adjacent" if config.candidate_detection.origin_adjacent_only else ""
            day, run = sql_literal(config.run.detection_date), sql_literal(config.run.run_id)
            observe("stage_transition", stage="candidate_keys")
            keys = stage / "keys.parquet"
            if state.get("keys_sha256"):
                if sha256_file(keys) != state["keys_sha256"]:
                    raise PipelineError("Candidate key checksum mismatch")
            else:
                export(c, f"""SELECT DISTINCT asn_low,asn_high FROM updates {condition}
                    EXCEPT SELECT asn_low,asn_high FROM known""", keys, KEYS)
                state["keys_sha256"] = sha256_file(keys)
                write_json(stage / "checkpoint.json", state)
            c.execute(f"CREATE VIEW keys AS SELECT * FROM read_parquet({sql_literal(keys)})")
            for index, part in enumerate(dataset_files(observed)):
                observe(stage="candidate_evidence", source_file=part.name)
                target = stage / f"evidence-{index:06d}.parquet"
                previous = state["completed_parts"].get(str(index))
                if previous:
                    if sha256_file(target) != previous:
                        raise PipelineError("Evidence checkpoint checksum mismatch")
                    validate_parquet(target, CANDIDATE_PATHS)
                    continue
                c.execute(f"CREATE OR REPLACE VIEW matched AS SELECT e.* FROM read_parquet({sql_literal(part)}) e SEMI JOIN keys USING(asn_low,asn_high) "
                          + ("WHERE e.is_origin_adjacent" if condition else ""))
                missing = c.execute("""SELECT count(*) FROM matched e WHERE NOT EXISTS
                    (SELECT 1 FROM routes r WHERE r.observation_id=e.observation_id AND r.source_file=e.source_file
                    AND r.path_sequence_id=e.path_sequence_id AND r.as_path IS NOT NULL)""").fetchall()[0][0]
                if missing:
                    raise PipelineError("Missing update route evidence")
                export(c, f"""WITH lookup AS (SELECT r.observation_id,any_value(r.as_path) as_path
                    FROM routes r SEMI JOIN matched m USING(observation_id) GROUP BY r.observation_id)
                    SELECT CAST({day} AS DATE) detection_date,e.asn_low,e.asn_high,e.path_id,e.observation_id,
                    e.path_sequence_id,e.event_time,e.collector,e.peer_asn,e.prefix,e.origin_asn,r.as_path,
                    e.hop_index candidate_hop,e.is_origin_adjacent candidate_at_origin,e.source_file,
                    {run} pipeline_run_id FROM matched e JOIN lookup r USING(observation_id)""", target, CANDIDATE_PATHS)
                state["completed_parts"][str(index)] = sha256_file(target)
                write_json(stage / "checkpoint.json", state)
            files = [stage / f"evidence-{i:06d}.parquet" for i in range(len(dataset_files(observed)))]
            c.read_parquet([str(p) for p in files]).create_view("support")
            cfg = config.candidate_detection
            c.execute(f"""CREATE TEMP TABLE aggregate AS SELECT asn_low,asn_high,min(event_time) first_seen,
                max(event_time) last_seen,count(*) observation_count,count(DISTINCT prefix) unique_prefix_count,
                count(DISTINCT origin_asn) unique_origin_count,count(DISTINCT peer_asn) unique_peer_count,
                count(DISTINCT path_sequence_id) unique_path_count,count(DISTINCT observation_id) unique_observation_count,
                count(*) FILTER(WHERE candidate_at_origin) origin_adjacent_count,
                bool_or(as_path[candidate_hop+1]=asn_low) seen_low_to_high,
                bool_or(as_path[candidate_hop+1]=asn_high) seen_high_to_low FROM support GROUP BY asn_low,asn_high
                HAVING count(*)>={cfg.min_observations} AND count(DISTINCT path_sequence_id)>={cfg.min_unique_paths}
                AND count(DISTINCT peer_asn)>={cfg.min_unique_peers}""")
            final_stage = stage / "publish"
            final_stage.mkdir(exist_ok=True)
            export(c, f"""SELECT CAST({day} AS DATE) detection_date,*,seen_low_to_high AND seen_high_to_low is_bidirectional,
                CAST({sql_literal(config.sources.caida.snapshot_date)} AS DATE) baseline_snapshot,
                'CAIDA serial-1 inferred topology' baseline_source,{sql_literal(config.sources.caida.relationships_file)} baseline_file,
                {run} pipeline_run_id FROM aggregate ORDER BY asn_low,asn_high""",
                final_stage / "new_link_candidates.parquet", CANDIDATES)
            evidence_dir = final_stage / "candidate_paths"
            evidence_dir.mkdir(exist_ok=True)
            writer = PartitionWriter(evidence_dir, CANDIDATE_PATHS, config.parser.batch_rows)
            reader = c.sql("SELECT s.* FROM support s SEMI JOIN aggregate USING(asn_low,asn_high)").to_arrow_reader(config.parser.batch_rows)
            assert reader is not None
            for batch in reader:
                require_disk(output, max(16 * 1024**2, batch.nbytes * 4))
                writer.write_table(pa.Table.from_batches([batch]).cast(CANDIDATE_PATHS))
                sample()
            writer.publish()
            export(c, "SELECT * FROM known ORDER BY asn_low,asn_high", final_stage / "known_topology.parquet", KNOWN_TOPOLOGY)
            outputs = {}
            for name, expected in (("new_link_candidates.parquet", CANDIDATES), ("candidate_paths", CANDIDATE_PATHS), ("known_topology.parquet", KNOWN_TOPOLOGY)):
                path = final_stage / name
                outputs[name] = dict(rows=validate_parquet(path, expected), sha256=sha256_file(path))
            if profile.exists():
                peak_spill = max(peak_spill, read_json(profile).get("system_peak_temp_dir_size", 0))
            sample()
        # No output is advertised until all parts and aggregates validate.
        for name in outputs:
            destination = output / name
            if destination.exists():
                if sha256_file(destination) != outputs[name]["sha256"]:
                    raise PipelineError("Unpublished output differs; manual inspection required")
            else:
                (final_stage / name).replace(destination)
        result = dict(status="COMPLETE", outputs=outputs, identity=identity, plan=plan,
                      peak_sampled_temporary_bytes=peak_temp, peak_sampled_spill_bytes=peak_spill)
        write_json(output / "known_topology.manifest.json", {
            "source_run_id": config.run.run_id, "baseline_sha256": sha256_file(baseline),
            "compact_rib_manifest": str(rib_manifest.resolve()), "compact_rib_identity": rib_identity,
            "update_routes_sha256": sha256_file(routes), "update_edges_sha256": sha256_file(observed),
            "topology_sha256": sha256_file(output / "known_topology.parquet"),
            "candidate_sha256": sha256_file(output / "new_link_candidates.parquet"),
            "evidence_sha256": sha256_file(output / "candidate_paths"),
        })
        write_json(marker, result)
        with suppress(OSError):
            shutil.rmtree(stage)
        return result
    except BaseException as exc:
        state["status"] = "CANCELLED" if isinstance(exc, KeyboardInterrupt) else "FAILED"
        write_json(stage / "checkpoint.json", state)
        raise