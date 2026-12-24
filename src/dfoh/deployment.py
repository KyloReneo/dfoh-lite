"""Linux service entry point and offline deployment checks, never auto-start a job."""

import argparse
import importlib
import json
import os
import platform
import signal
import struct
import sys
import tempfile
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import psutil

from dfoh.config import load_config

RESERVE = 8 * 1024**3
SPILL = 4_000_000_000
DUCKDB_MEMORY = 512_000_000


@contextmanager
def cancellation_signals():
    """Use existing KeyboardInterrupt cleanup on service stop; restore handlers."""
    def cancel(signum, frame):
        raise KeyboardInterrupt(f"Cancellation requested by {signal.Signals(signum).name}")
    previous = {sig: signal.getsignal(sig) for sig in (signal.SIGTERM, signal.SIGINT)}
    try:
        for sig in previous:
            signal.signal(sig, cancel)
        yield
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)


def preflight(root: Path, config_path: Path, data_root: Path, *, smoke: bool = False,
              ram_headroom_mib: int = 512) -> dict:
    """Read-only inspection except an optional tiny temporary fixture smoke run."""
    root, data_root = root.resolve(), data_root.expanduser()
    errors: list[str] = []
    warnings: list[str] = []
    if not data_root.is_absolute():
        raise ValueError("--data-root must be absolute")
    path = config_path if config_path.is_absolute() else root / config_path
    cfg = load_config(path, root=root)
    # Report the exact proposed override without mutating persisted run metadata.
    for name in ("raw", "interim", "processed"):
        setattr(cfg.paths, name, data_root / name)
    if not platform.system() == "Linux":
        errors.append("Host is not Linux; Ubuntu server deployment is unverified")
    elif platform.freedesktop_os_release().get("ID") != "ubuntu" or platform.freedesktop_os_release().get("VERSION_ID") not in {"24.04", "26.04"}:
        warnings.append("Host is Linux but not Ubuntu 24.04/26.04")
    if sys.version_info < (3, 11) or struct.calcsize("P") != 8:
        errors.append("Require Python >=3.11, 64-bit")
    if sys.version_info[:2] != (3, 12):
        warnings.append("Python 3.12 is the recommended isolated server runtime; package support remains >=3.11")
    if sys.prefix == sys.base_prefix:
        errors.append("Python virtual environment is not active")
    imports = {}
    for module in ("yaml", "pydantic", "requests", "pyarrow", "duckdb", "typer", "rich", "psutil", "ijson", "tzdata", "networkx"):
        try:
            obj = importlib.import_module(module)
            imports[module] = getattr(obj, "__version__", "import OK")
        except (ImportError, OSError) as exc:
            errors.append(f"Dependency {module}: {exc}")
    parser = None
    try:
        from dfoh.ingestion.mrt_parser import MRTParser
        parser = MRTParser(cfg.parser).backend
        if parser == "jsonl":
            errors.append("Server config selects fixture-only parser")
    except Exception as exc:
        errors.append(f"BGPKIT unavailable: {exc}")
    ancestor = data_root
    while not ancestor.exists() and ancestor != ancestor.parent:
        ancestor = ancestor.parent
    free = psutil.disk_usage(str(ancestor)).free
    if not data_root.is_dir():
        errors.append("External data root does not exist; create it with service-user ownership")
    if not os.access(ancestor, os.W_OK | os.X_OK):
        errors.append("Data root/parent is not writable/searchable")
    if free < RESERVE + SPILL + 64 * 1024**2:
        errors.append("Insufficient disk: require 8GiB reserve + 4GB spill allowance + 64MiB initial headroom")
    ram = psutil.virtual_memory()
    needed_ram = DUCKDB_MEMORY + ram_headroom_mib * 1024**2
    if ram.available < needed_ram:
        errors.append("Available RAM below DuckDB limit plus requested process/OS headroom")
    probes: dict[str, Any] = {}
    try:
        import duckdb
        with duckdb.connect(config={"memory_limit": "512MB", "threads": "1", "temp_directory": "",
                                   "max_temp_directory_size": "4GB"}) as c:
            probes["duckdb"] = c.execute("SELECT 1").fetchall() == [(1,)]
            probes["duckdb_version"] = duckdb.__version__
        import io

        import pyarrow as pa
        import pyarrow.parquet as pq
        buffer = io.BytesIO()
        pq.write_table(pa.table({"test": [1]}), buffer, compression="zstd")
        probes["parquet_zstd"] = pq.read_table(pa.BufferReader(buffer.getvalue())).num_rows == 1
    except Exception as exc:
        errors.append(f"Native DuckDB/Arrow probe failed: {exc}")
    smoke_result = None
    if smoke:
        try:
            from dfoh.ingestion.pipeline import Pipeline
            data = cfg.model_dump(mode="json")
            with tempfile.TemporaryDirectory(prefix="dfoh-server-smoke-") as temporary:
                data["paths"] = {n: str(Path(temporary) / n) for n in ("raw", "interim", "processed")}
                data["parser"].update(backend="jsonl", batch_rows=2, persist_mrt_records=True)
                data["storage"]["parquet_row_group_size"] = 2
                # Shipped fixture has fixed historical dates. Do not use production settings.
                from dfoh.config import Config
                fixture = Config().model_dump(mode="json")
                fixture.update(paths=data["paths"], parser=data["parser"], storage=data["storage"])
                fixtures = root / "tests/fixtures"
                pipeline = Pipeline(Config.model_validate(fixture))
                report = pipeline.run(fixture_caida=fixtures / "caida_as_rel_sample.txt",
                                      fixture_mrt=[(fixtures / "mrt_records_sample.jsonl", "update")])
                if report["candidate_edge_count"] != 1 or report["total_mrt_records"] != 5:
                    raise ValueError("Unexpected fixture smoke counts")
                smoke_result = dict(status="PASS", elements=5, candidates=1, outputs="temporary, removed")
        except Exception as exc:
            errors.append(f"Fixture smoke failed: {exc}")
    warnings += ["RAM estimate is initial headroom, not a bound for full Python graphs/exports",
                 "SSD type, filesystem durability and cgroup limits require server/operator verification",
                 "Legacy unfinished Windows checkpoints are workspace-bound; do not silently migrate them",
                 "DuckDB catalogs need compatible engine storage versions and their referenced Parquet bundle"]
    return dict(status="BLOCKED" if errors else "READY", errors=errors, warnings=warnings,
                platform=platform.platform(), python=sys.version, venv=sys.prefix,
                logical_cpus=psutil.cpu_count(), total_ram_bytes=ram.total, available_ram_bytes=ram.available,
                estimated_min_available_ram_bytes=needed_ram, data_root=str(data_root), free_disk_bytes=free,
                minimum_free_disk_bytes=RESERVE + SPILL + 64 * 1024**2,
                limits=dict(workers=1, duckdb_memory_bytes=DUCKDB_MEMORY, duckdb_threads=1,
                            maximum_spill_bytes=SPILL, minimum_disk_reserve_bytes=RESERVE),
                parser_backend=parser, dependencies=imports, native_probes=probes, smoke=smoke_result,
                proposed_paths=cfg.paths.model_dump(mode="json"))


def preflight_main() -> None:
    parser = argparse.ArgumentParser(description="Offline server checks; no downloads or production processing")
    parser.add_argument("--root", type=Path, default=Path.cwd())
    parser.add_argument("--config", type=Path, default=Path("configs/server.yaml"))
    parser.add_argument("--data-root", type=Path, required=True)
    parser.add_argument("--smoke", action="store_true", help="Run only the five-element synthetic fixture in temporary storage")
    parser.add_argument("--ram-headroom-mib", type=int, default=512)
    args = parser.parse_args()
    if args.ram_headroom_mib < 0:
        parser.error("RAM headroom must be nonnegative")
    result = preflight(args.root, args.config, args.data_root, smoke=args.smoke,
                       ram_headroom_mib=args.ram_headroom_mib)
    print(json.dumps(result, indent=2, default=str))
    raise SystemExit(0 if result["status"] == "READY" else 1)


def main() -> None:
    parser = argparse.ArgumentParser(description="Single Linux worker; graceful SIGTERM/SIGINT")
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--data-root", type=Path, required=True)
    parser.add_argument("command", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    if platform.system() != "Linux":
        parser.error("Service wrapper requires Linux (fcntl worker lock)")
    root, data_root = args.root.resolve(), args.data_root.expanduser()
    if not data_root.is_absolute() or not data_root.is_dir():
        parser.error("Data root must be an existing absolute directory")
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if not command:
        parser.error("Supply an explicit dfoh command after --; no job is selected automatically")
    fcntl: Any = importlib.import_module("fcntl")
    with (data_root / ".dfoh-worker.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            parser.error("Another service worker owns this data root")
        os.environ["DFOH_DATA_ROOT"] = str(data_root)
        os.environ["DFOH_ROOT"] = str(root)
        os.environ["NO_COLOR"] = "1"
        from dfoh.cli import app
        with cancellation_signals():
            app(args=["--root", str(root), *command])


if __name__ == "__main__":
    main()