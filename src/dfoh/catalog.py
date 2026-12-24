"""Portable views-only catalog; canonical Parquet is never imported or modified."""

import os
import re
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import pyarrow.parquet as pq

from dfoh.exceptions import PipelineError
from dfoh.ingestion.manifest import read_json, sha256_file
from dfoh.paths import manifest_reference
from dfoh.preprocessing.schemas import dataset_files


def literal(value: Any) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, int):
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"


@contextmanager
def open_catalog(path: Path, *, read_only: bool = True):
    """Relative views are rooted at the catalog directory, independently of cwd."""
    with duckdb.connect(str(path.resolve()), read_only=read_only,
                        config={"memory_limit": "512MB", "threads": "1",
                                "autoinstall_known_extensions": "false",
                                "autoload_known_extensions": "false"}) as connection:
        connection.execute("SET file_search_path=?", [str(path.resolve().parent)])
        yield connection


def current_specs(root: Path) -> list[dict]:
    processed = root / "data/processed"
    caida = processed / "caida-baseline-real/2024-04-15"
    rib = processed / "rib-compact-full/2024-04-15/rrc00-2024-04-15-rib-compact-full-v1/rib_compact"
    candidates = processed / "candidates-two-pass-real-30m-v1"
    updates = root / "data/interim/real-30m-v1/2024-04-15/combined"
    export = candidates / "dfoh-export-v1"
    cm, rm = read_json(caida / "dataset_manifest.json"), read_json(rib / "dataset_manifest.json")
    km, em = read_json(candidates / "candidate_manifest.json"), read_json(export / "dfoh_export_manifest.json")
    checkpoint = read_json(updates / "stage_state.json")["combined_updates"]
    handoff = read_json(candidates / "known_topology.manifest.json")
    if any(m.get("status") != "COMPLETE" for m in (cm, rm, km, em, checkpoint)):
        raise PipelineError("Catalog requires completed publications/checkpoint")
    if read_json(rib / "_compact.json").get("outputs") != rm["outputs"]:
        raise PipelineError("RIB publication disagrees with manifest")
    if read_json(caida / "publication_status.json")["manifest_sha256"] != sha256_file(caida / "dataset_manifest.json"):
        raise PipelineError("CAIDA publication checksum mismatch")
    result = []

    def add(name, path, digest, rows, size, source, dates, parents, manifest):
        result.append(dict(name=name, path=path, digest=digest, rows=rows, size=size,
                           source=source, dates=dates, parents=parents, manifest=manifest))

    entry = cm["datasets"]["baseline_edges"]
    add("caida_baseline", caida / "baseline_edges.parquet", entry["sha256"], entry["row_count"],
        entry["byte_size"], "CAIDA", ("2024-04-01", "2024-04-01"), "raw_caida", caida / "dataset_manifest.json")
    for name, key in (("rib_edges", "edges"), ("rib_paths", "paths"), ("rib_rejection_examples", "rejections")):
        e = rm["outputs"][key]
        add(name, rib / e["path"], e["sha256"], e["rows"], e["size_bytes"], "compact_RIB",
            ("2024-04-15", "2024-04-15"), "raw_rib", rib / "dataset_manifest.json")
    for name, key in (("known_topology", "known_topology.parquet"),
                      ("new_edge_candidates_30m", "new_link_candidates.parquet"),
                      ("candidate_evidence_30m", "candidate_paths")):
        e = km["outputs"][key]
        add(name, candidates / key, e["sha256"], e["rows"], None, "candidate_handoff",
            ("2024-04-15T00:00:00Z", "2024-04-15T00:30:00Z"),
            "caida_baseline,rib_edges" if name == "known_topology" else "known_topology,update_routes_30m,update_edges_30m",
            candidates / "candidate_manifest.json")
    for name, key in (("update_routes_30m", "routes_clean"), ("update_edges_30m", "observed_edges")):
        digest = checkpoint["checksums"][key]
        handoff_key = "update_routes_sha256" if key == "routes_clean" else "update_edges_sha256"
        if handoff[handoff_key] != digest or em["input_hashes"][handoff_key] != digest:
            raise PipelineError("Update lineage manifests disagree")
        add(name, updates / key, digest, None, None, "detailed_updates",
            ("2024-04-15T00:00:00Z", "2024-04-15T00:30:00Z"), "six_raw_updates", updates / "stage_state.json")
    for name, key in (("dfoh_new_edges_30m", "dfoh_new_edges"),
                      ("dfoh_new_edge_evidence_30m", "dfoh_new_edge_evidence")):
        e = em["outputs"][key]
        add(name, export / f"{key}.parquet", e["sha256"], e["rows"], e["size_bytes"], "DFOH_export",
            ("2024-04-15T00:00:00Z", "2024-04-15T00:30:00Z"),
            "new_edge_candidates_30m,candidate_evidence_30m,update_routes_30m,update_edges_30m",
            export / "dfoh_export_manifest.json")
    return result


def inspect_spec(spec: dict, catalog_parent: Path) -> dict:
    path = spec["path"]
    files = dataset_files(path)
    if len(set(p.resolve() for p in files)) != len(files):
        raise PipelineError("Duplicate published part path")
    parts = read_json(path / "_dataset.json")["parts"] if path.is_dir() else None
    rows = size = 0
    version = None
    first_schema = None
    for index, part in enumerate(files):
        if part.suffix != ".parquet" or not part.resolve().is_relative_to(catalog_parent.resolve()):
            raise PipelineError("Catalog part must be a published Parquet inside the data bundle")
        parquet = pq.ParquetFile(part)
        metadata = parquet.schema_arrow
        current = (metadata.metadata or {}).get(b"schema_version", b"").decode()
        if not current or (version is not None and version != current):
            raise PipelineError("Inconsistent or missing schema version")
        if first_schema is not None and not first_schema.equals(metadata, check_metadata=False):
            raise PipelineError("Partition schemas disagree")
        first_schema, version = metadata, current
        if parts is not None:
            entry = parts[index]
            if (entry["rows"] != parquet.metadata.num_rows
                    or entry.get("sha256") != sha256_file(part)):
                raise PipelineError(f"Published part checksum/rows mismatch: {part}")
        rows += parquet.metadata.num_rows
        size += part.stat().st_size
    digest = sha256_file(path)
    if digest != spec["digest"] or (spec["rows"] is not None and rows != spec["rows"]):
        raise PipelineError(f"Manifest checksum/count mismatch: {path}")
    if spec["size"] is not None and size != spec["size"]:
        raise PipelineError(f"Manifest size mismatch: {path}")
    return dict(dataset_name=spec["name"], source_type=spec["source"],
                path=Path(os.path.relpath(path, catalog_parent)).as_posix(), schema_version=version,
                row_count=rows, byte_size=size, sha256_or_digest=digest,
                date_start=spec["dates"][0], date_end=spec["dates"][1], publication_status="COMPLETE",
                files=[Path(os.path.relpath(p, catalog_parent)).as_posix() for p in files],
                manifest=Path(os.path.relpath(spec["manifest"], catalog_parent)).as_posix(),
                parents=spec["parents"])


def load_specs(path: Path) -> list[dict]:
    """Portable JSON recipe; paths resolve relative to the recipe, not old manifests."""
    document = read_json(path)
    result = []
    for entry in document.get("datasets", []):
        manifest = manifest_reference(entry["manifest"], path)
        content = read_json(manifest)
        if content.get("status") != "COMPLETE":
            raise PipelineError(f"Incomplete recipe manifest: {manifest}")
        key = entry["key"]
        record = content.get("outputs", content.get("datasets", {}))[key]
        data_path = manifest_reference(entry["path"], path)
        result.append(dict(name=entry["name"], path=data_path, digest=record["sha256"],
            rows=record.get("rows", record.get("row_count")),
            size=record.get("size_bytes", record.get("byte_size")), source=entry["source_type"],
            dates=(entry.get("date_start"), entry.get("date_end")),
            parents=entry.get("parents", ""), manifest=manifest))
    if not result:
        raise PipelineError("Catalog recipe must declare at least one completed dataset")
    return result


def build_catalog(output: Path, root: Path, specs: list[dict] | None = None) -> dict:
    output = output.resolve()
    if output.exists():
        raise PipelineError("Catalog already exists; refusing replacement")
    inventory = [inspect_spec(s, output.parent) for s in (specs if specs is not None else current_specs(root))]
    if len({i["dataset_name"] for i in inventory}) != len(inventory):
        raise PipelineError("Duplicate catalog dataset names")
    reserved = {"dataset_inventory", "dataset_lineage", "dataset_quality"}
    if any(i["dataset_name"] in reserved for i in inventory):
        raise PipelineError("Dataset name conflicts with reserved catalog metadata view")
    output.parent.mkdir(parents=True, exist_ok=True)
    with open_catalog(output, read_only=False) as connection:
        connection.execute("BEGIN")
        for item in inventory:
            if not re.fullmatch(r"[a-z][a-z0-9_]*", item["dataset_name"]):
                raise PipelineError("Unsafe catalog view name")
            paths = "[" + ",".join(literal(p) for p in item["files"]) + "]"
            connection.execute(f"CREATE VIEW {item['dataset_name']} AS SELECT * FROM read_parquet({paths},hive_partitioning=false)")
        columns = ["dataset_name", "source_type", "path", "schema_version", "row_count", "byte_size",
                   "sha256_or_digest", "date_start", "date_end", "publication_status"]
        values = ",".join("(" + ",".join(literal(item[k]) for k in columns) + ")" for item in inventory)
        connection.execute(f"CREATE VIEW dataset_inventory AS SELECT * FROM (VALUES {values}) t({','.join(columns)})")
        values = ",".join("(" + ",".join(literal(item[k]) for k in ("dataset_name", "parents", "manifest")) + ")" for item in inventory)
        connection.execute(f"CREATE VIEW dataset_lineage AS SELECT * FROM (VALUES {values}) t(dataset_name,parents,manifest_path)")
        connection.execute("CREATE VIEW dataset_quality AS SELECT dataset_name,publication_status,'PASS' checksum_validation,'PASS' footer_schema_rows_validation,'not_repeated' full_semantic_audit FROM dataset_inventory")
        connection.execute("COMMIT")
    return validate_catalog(output)


def validate_catalog(path: Path) -> dict:
    with open_catalog(path) as connection:
        if connection.execute("SELECT count(*) FROM duckdb_tables() WHERE NOT internal").fetchall()[0][0]:
            raise PipelineError("Physical tables found in views-only catalog")
        inventory = connection.execute("SELECT dataset_name,row_count,path,sha256_or_digest FROM dataset_inventory").fetchall()
        counts = {}
        for name, expected, relative, digest in inventory:
            if sha256_file(path.resolve().parent / relative) != digest:
                raise PipelineError(f"Catalog dataset changed: {name}")
            count = connection.execute(f'SELECT count(*) FROM "{name}"').fetchall()[0][0]
            if count != expected:
                raise PipelineError(f"Catalog view count mismatch: {name}")
            counts[name] = count
        sql = connection.execute("SELECT sql FROM duckdb_views() WHERE NOT internal").fetchall()
        if any(re.search(r"[A-Za-z]:[\\/]|'/|file://", row[0]) for row in sql):
            raise PipelineError("Absolute path in catalog view definition")
        return dict(status="PASS", views=counts, metadata_views=["dataset_inventory", "dataset_lineage", "dataset_quality"],
                    physical_tables=0, catalog_bytes=path.stat().st_size)


def query_catalog(path: Path, sql: str) -> dict:
    with open_catalog(path) as connection:
        statements = connection.extract_statements(sql)
        if len(statements) != 1 or statements[0].type != duckdb.StatementType.SELECT:
            raise PipelineError("Catalog query accepts a single read-only SELECT")
        result = connection.execute(sql)
        rows = result.fetchmany(1001)
        return dict(columns=[c[0] for c in result.description], rows=rows[:1000], truncated=len(rows) > 1000)


def add_customer_cones(catalog: Path, directory: Path) -> dict:
    """Transactionally add a validated relative Parquet view and metadata only."""
    manifest = read_json(directory / "dataset_manifest.json")
    if manifest.get("status") != "COMPLETE" or manifest.get("snapshot_date") != "2024-04-01":
        raise PipelineError("Customer-cone publication is not complete/matching")
    if sha256_file(directory / "quality_report.json") != manifest["quality_report_sha256"]:
        raise PipelineError("Customer-cone quality report changed")
    entry = manifest["outputs"]["customer_cones"]
    item = inspect_spec(dict(name="customer_cones", path=directory / entry["path"], digest=entry["sha256"],
                             rows=entry["rows"], size=entry["size_bytes"], source="CAIDA_customer_cones",
                             dates=("2024-04-01", "2024-04-01"), parents="raw_caida_customer_cones",
                             manifest=directory / "dataset_manifest.json"), catalog.resolve().parent)
    with open_catalog(catalog, read_only=False) as c:
        c.execute("BEGIN")
        c.execute(f"CREATE VIEW customer_cones AS SELECT * FROM read_parquet({literal(item['path'])})")
        for view, columns, values in (
            ("dataset_inventory", ["dataset_name", "source_type", "path", "schema_version", "row_count", "byte_size",
                                   "sha256_or_digest", "date_start", "date_end", "publication_status"], None),
            ("dataset_lineage", ["dataset_name", "parents", "manifest_path"],
             [item["dataset_name"], item["parents"], item["manifest"]]),
        ):
            rows = c.execute(f"SELECT * FROM {view}").fetchall()
            rows.append(tuple(values if values is not None else [item[k] for k in columns]))
            sql = ",".join("(" + ",".join(literal(v) for v in row) + ")" for row in rows)
            c.execute(f"CREATE OR REPLACE VIEW {view} AS SELECT * FROM (VALUES {sql}) t({','.join(columns)})")
        c.execute("COMMIT")
    return validate_catalog(catalog)


def add_cone_enrichment(catalog: Path, directory: Path) -> dict:
    manifest = read_json(directory / "customer_cone_enrichment_manifest.json")
    if manifest.get("status") != "COMPLETE":
        raise PipelineError("Enrichment publication incomplete")
    items = []
    for name, key in (("dfoh_new_edges_30m_customer_cones", "dfoh_new_edges_customer_cones"),
                      ("dfoh_new_edge_evidence_30m_customer_cones", "dfoh_new_edge_evidence_customer_cones")):
        e = manifest["outputs"][key]
        items.append(inspect_spec(dict(name=name, path=directory / e["path"], digest=e["sha256"],
            rows=e["rows"], size=e["size_bytes"], source="customer_cone_enrichment",
            dates=("2024-04-15T00:00:00Z", "2024-04-15T00:30:00Z"),
            parents="customer_cones,dfoh_new_edges_30m,dfoh_new_edge_evidence_30m",
            manifest=directory / "customer_cone_enrichment_manifest.json"), catalog.resolve().parent))
    with open_catalog(catalog, read_only=False) as c:
        c.execute("BEGIN")
        for item in items:
            c.execute(f"CREATE VIEW {item['dataset_name']} AS SELECT * FROM read_parquet({literal(item['path'])})")
        for view, columns in (
            ("dataset_inventory", ["dataset_name", "source_type", "path", "schema_version", "row_count", "byte_size",
                                   "sha256_or_digest", "date_start", "date_end", "publication_status"]),
            ("dataset_lineage", ["dataset_name", "parents", "manifest_path"]),
        ):
            rows = c.execute(f"SELECT * FROM {view}").fetchall()
            for item in items:
                row = dict(item, manifest_path=item["manifest"])
                rows.append(tuple(row[k] for k in columns))
            values = ",".join("(" + ",".join(literal(v) for v in row) + ")" for row in rows)
            c.execute(f"CREATE OR REPLACE VIEW {view} AS SELECT * FROM (VALUES {values}) t({','.join(columns)})")
        c.execute("COMMIT")
    return validate_catalog(catalog)


def add_peeringdb(catalog: Path, directory: Path, *, preobservation: bool = False) -> dict:
    manifest = read_json(directory / "dataset_manifest.json")
    if manifest.get("status") != "COMPLETE" or str(manifest.get("snapshot_date", "9999")) > "2024-04-15":
        raise PipelineError("Incomplete historical PeeringDB publication")
    if preobservation:
        cutoff = datetime(2024, 4, 15, tzinfo=UTC)
        try:
            recorded_cutoff = datetime.fromisoformat(manifest["eligibility_cutoff"])
            latest = datetime.fromisoformat(manifest["latest_generation_utc"])
            valid = recorded_cutoff == cutoff and latest.tzinfo is not None and latest < cutoff
        except (KeyError, TypeError, ValueError):
            valid = False
        if not valid:
            raise PipelineError("PeeringDB snapshot lacks pre-observation eligibility")
    items = []
    for key, e in manifest["outputs"].items():
        name = "peeringdb_" + key
        if name not in {"peeringdb_networks", "peeringdb_network_ix", "peeringdb_network_facility",
                        "peeringdb_exchanges", "peeringdb_facilities"}:
            raise PipelineError("Unexpected PeeringDB table")
        if preobservation:
            name += "_preobservation"
        items.append(inspect_spec(dict(name=name, path=directory/e["path"], digest=e["sha256"],
            rows=e["rows"], size=e["size_bytes"], source="historical_PeeringDB",
            dates=(manifest["snapshot_date"], manifest["snapshot_date"]),
            parents="raw_peeringdb_" + manifest["snapshot_date"].replace("-", "_"),
            manifest=directory/"dataset_manifest.json"), catalog.resolve().parent))
    with open_catalog(catalog, read_only=False) as c:
        c.execute("BEGIN")
        for item in items:
            c.execute(f"CREATE VIEW {item['dataset_name']} AS SELECT * FROM read_parquet({literal(item['path'])})")
        for view, columns in (
            ("dataset_inventory", ["dataset_name", "source_type", "path", "schema_version", "row_count", "byte_size",
                                   "sha256_or_digest", "date_start", "date_end", "publication_status"]),
            ("dataset_lineage", ["dataset_name", "parents", "manifest_path"]),
        ):
            rows = c.execute(f"SELECT * FROM {view}").fetchall()
            rows += [tuple(dict(item, manifest_path=item["manifest"])[k] for k in columns) for item in items]
            values = ",".join("(" + ",".join(literal(v) for v in row) + ")" for row in rows)
            c.execute(f"CREATE OR REPLACE VIEW {view} AS SELECT * FROM (VALUES {values}) t({','.join(columns)})")
        c.execute("COMMIT")
    return validate_catalog(catalog)


def add_peeringdb_enrichment(catalog: Path, directory: Path) -> dict:
    manifest = read_json(directory / "peeringdb_enrichment_manifest.json")
    if (manifest.get("status") != "COMPLETE" or manifest.get("snapshot_filename_date") != "2024-04-13"
            or datetime.fromisoformat(manifest["generation_max_timestamp"]) >= datetime(2024, 4, 15, tzinfo=UTC)):
        raise PipelineError("Enrichment is not leakage-safe/complete")
    items = []
    for name, key in (("dfoh_new_edges_30m_peeringdb", "dfoh_new_edges_peeringdb"),
                      ("dfoh_new_edge_evidence_30m_peeringdb", "dfoh_new_edge_evidence_peeringdb")):
        e = manifest["outputs"][key]
        items.append(inspect_spec(dict(name=name, path=directory / e["path"], digest=e["sha256"],
            rows=e["rows"], size=e["size_bytes"], source="preobservation_PeeringDB_enrichment",
            dates=("2024-04-15T00:00:00Z", "2024-04-15T00:30:00Z"),
            parents="dfoh_new_edges_30m,dfoh_new_edge_evidence_30m,peeringdb_networks_preobservation,peeringdb_network_ix_preobservation,peeringdb_network_facility_preobservation",
            manifest=directory / "peeringdb_enrichment_manifest.json"), catalog.resolve().parent))
    with open_catalog(catalog, read_only=False) as c:
        c.execute("BEGIN")
        for item in items:
            c.execute(f"CREATE VIEW {item['dataset_name']} AS SELECT * FROM read_parquet({literal(item['path'])})")
        for view, columns in (
            ("dataset_inventory", ["dataset_name", "source_type", "path", "schema_version", "row_count", "byte_size",
                                   "sha256_or_digest", "date_start", "date_end", "publication_status"]),
            ("dataset_lineage", ["dataset_name", "parents", "manifest_path"]),
        ):
            rows = c.execute(f"SELECT * FROM {view}").fetchall()
            rows += [tuple(dict(item, manifest_path=item["manifest"])[k] for k in columns) for item in items]
            values = ",".join("(" + ",".join(literal(v) for v in row) + ")" for row in rows)
            c.execute(f"CREATE OR REPLACE VIEW {view} AS SELECT * FROM (VALUES {values}) t({','.join(columns)})")
        c.execute("COMMIT")
    return validate_catalog(catalog)