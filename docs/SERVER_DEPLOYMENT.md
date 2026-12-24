# Ubuntu 26.04 server deployment — isolated Python 3.12

## Readiness boundary

No production run is started by installation, preflight or the example unit.
Run all checks **on the target server** before enabling a processing service.
Windows local checks cannot certify Linux native wheels, service permissions,
SSD filesystem semantics, systemd or cgroup limits. This is a one-worker initial
deployment, not a full-day capacity benchmark.

## Runtime policy and obtaining Python 3.12

**Recommended server runtime: 64-bit Python 3.12 in `.venv`.** Package support
remains Python >=3.11; Ubuntu 24.04 remains supported. Do not assume Ubuntu 26.04's
`python3` is 3.12. Never replace `/usr/bin/python3`, use update-alternatives for
the OS interpreter, or run global `pip install`.

Provision Python 3.12 separately, outside this repository's setup script. Options:

- Ask the administrator for an approved side-by-side Python 3.12 installation,
  including its venv/ensurepip support. A package source must explicitly support
  Ubuntu 26.04; do not install packages built for a different Ubuntu release.
- Use an organization-approved user-local `uv` installation (verify its release
  using your normal supply-chain policy), then:

  ```bash
  uv python install 3.12
  export PYTHON312="$(uv python find 3.12)"
  "$PYTHON312" --version
  ```

  This downloads a separate managed interpreter, not PeeringDB/BGP data, and does
  not replace system Python. Install/provision uv separately using its official
  instructions at https://docs.astral.sh/uv/getting-started/installation/ . Do not
  pipe an unreviewed installer into a privileged shell.
- An administrator may build an approved CPython 3.12 release into a separate
  prefix with `make altinstall`; required build libraries and release signature
  verification are provisioning tasks, not actions performed by our setup script.

## Installation (adapt owner and clone URL)

```bash
# Clone your reviewed repository into /opt/dfoh-lite (or another chosen workspace).
# The invoking deployment user must own this checkout and its .venv.
cd /opt/dfoh-lite
# An administrator provisions the data directory/service account separately:
sudo useradd --system --home /srv/dfoh --shell /usr/sbin/nologin dfoh
sudo install -d -o dfoh -g dfoh -m 0750 /srv/dfoh
# Run setup as a user authorized to write /srv/dfoh, with the approved 3.12:
DFOH_DATA_ROOT=/srv/dfoh PYTHON312=/path/to/python3.12 bash scripts/setup_linux.sh
```

The setup script contains **no sudo**, global package installation, system-Python
replacement, service start, dataset download or production processing. It creates
`.venv` only if absent, refuses an incompatible existing venv, upgrades pip inside
it, installs exactly `.[dev,bgpkit]`, checks dependency consistency and all required
imports, and runs the existing preflight. It stops with a clear error if 3.12,
venv support, dependency installation, imports or preflight fail. A failure leaves
the isolated environment for diagnosis rather than deleting it. Re-run setup
after fixing provisioning; no collected result files are removed. `--help` is safe.

If the checkout owner differs from service user `dfoh`, grant approved group/ACL
access to the SSD (or use another operator-owned test data root for initial setup),
then run preflight again **as the service user**. Do not make storage world-writable.
Ensure the service user can read the checkout/venv, execute parent directories and
read the separately installed base interpreter backing the venv. A user-local uv
interpreter hidden in another user's home will not work for the service: provision
an approved shared-prefix interpreter or use an appropriate service-user setup.

`pybgpkit-parser` is the package, `pybgpkit_parser` the import. Linux wheels must
match architecture/Python/glibc; if unavailable, install the documented BGPKIT
Rust CLI and select that backend deliberately. Never substitute fixture JSONL
as a production fallback. Setup intentionally requires Python 3.12 even though
the package supports >=3.11. Native DuckDB/Arrow/Zstandard and parser imports are probed
without downloading or decoding any real source. No GUI/PowerShell is required.

## Configuration and hardware checks

```bash
cd /opt/dfoh-lite
.venv/bin/python --version   # Must be 3.12.x for this deployment
.venv/bin/python -m pip check
.venv/bin/python -c "import pybgpkit_parser, pyarrow, duckdb, networkx, pydantic, ijson, psutil"
.venv/bin/python -m pytest -q
.venv/bin/python -m ruff check .
.venv/bin/python -m mypy src/dfoh
sudo -u dfoh .venv/bin/python scripts/server_preflight.py \
  --root /opt/dfoh-lite --config configs/server.yaml --data-root /srv/dfoh
# Optional ONLY tiny synthetic five-element job, in temporary storage:
sudo -u dfoh .venv/bin/python scripts/server_preflight.py \
  --root /opt/dfoh-lite --config configs/server.yaml --data-root /srv/dfoh --smoke
```

Preflight reports CPUs, RAM, free disk, dependencies/parser and exact effective
paths. It never creates the data root, downloads data, or modifies results. Smoke
uses only committed synthetic fixtures and cleans its temporary outputs. It may
be blocked by the same reserve guard if the OS temp filesystem has <8GiB free;
place TMPDIR on the approved SSD if needed. Data root must exist and be writable.
`networkx` is declared in the existing dev extra for the requested environment
validation; it does not change graph algorithms or production detection logic.

DuckDB execution limits remain 512MB, threads=1, spill<=4GB (decimal units as
DuckDB uses). The invariant free-disk reserve is 8GiB. Initial preflight requires
8GiB + 4GB spill allowance +64MiB, **not sufficient space for arbitrary full runs**.
Stage-specific guards may require more actual/estimated output working space.
Initial RAM screen is 512MB DuckDB +512MiB configurable process/OS headroom;
graph adjacency/BFS/Python exports may need much more. No CPU/RAM/disk capacity
is hard-coded as the server's hardware. Inspect cgroup limits and SSD type on
the target; DuckDB memory_limit is not a process-wide or Python RSS limit.

`DFOH_DATA_ROOT=/srv/dfoh` is an explicit opt-in override for raw/interim/processed.
Its absence preserves old config fingerprints. It must remain identical for
resume. `--root`/DFOH_ROOT selects code/config cwd, not the external SSD itself.
Use a NEW run ID/config for server jobs. Do not copy Windows unfinished ledgers
and silently rebase them. One-field historical_update_days legacy compatibility
is accepted only for missing field +current default 1; nondefault changes still
reject. The server template intentionally uses history=0 and a 30-minute window;
do not apply it to legacy runs that require default=1 compatibility.

## Minimal systemd example

`deploy/dfoh-preflight.service` is safe: ExecStart runs read-only preflight only.
Adapt User, Group, WorkingDirectory and paths, then:

```bash
sudo cp deploy/dfoh-preflight.service /etc/systemd/system/
sudo systemd-analyze verify /etc/systemd/system/dfoh-preflight.service
sudo systemctl daemon-reload
sudo systemctl start dfoh-preflight.service
journalctl -u dfoh-preflight.service -n 100 --no-pager
```

For a later **explicitly approved** processing unit, replace ExecStart with the
service wrapper and the exact selected CLI stage. Example shape (NOT executed):

```ini
ExecStart=/opt/dfoh-lite/.venv/bin/python -m dfoh.deployment --root /opt/dfoh-lite --data-root /srv/dfoh -- parse updates --config configs/server.yaml
KillSignal=SIGTERM
KillMode=mixed
TimeoutStopSec=300
Restart=no
```

This example stage requires the already verified configured update raw inputs;
it does not download them. Do not use `run` unless a production download/process
plan has separately been approved. The wrapper holds an OS flock per data root
for the worker's lifetime (released on exit), rejects a second worker, and
translates SIGTERM/SIGINT to KeyboardInterrupt so existing cancellation and
unpublished-part cleanup can run. Python/native calls can delay signal handling;
the stop timeout must allow native operations to return. SIGKILL/power loss
cannot write CANCELLED; last status may be RUNNING and checkpoints govern resume.
Do not configure aggressive automatic restarts or cgroup OOM limits and assume
they provide graceful cancellation.

## Monitoring and stage-specific resume

```bash
journalctl -u YOUR-PROCESSING-UNIT -f
DFOH_DATA_ROOT=/srv/dfoh .venv/bin/dfoh --root /opt/dfoh-lite status \
  --run-id rrc00-2024-04-15-server-30m-v1 --config configs/server.yaml
# ONLY after the previous worker stopped, same config/root/run ID:
.venv/bin/python -m dfoh.deployment --root /opt/dfoh-lite --data-root /srv/dfoh -- \
  resume --run-id rrc00-2024-04-15-server-30m-v1 --config configs/server.yaml
```

Resume is scoped to saved source batches/compact parsing, not an automatic
full-pipeline continuation. Two-pass candidates resume via the same two-pass
command; failed feature calculations retry the original feature command, not
`resume`. Feature timestamp validation defaults to update-only intervals; earlier
observations require explicit checksum-bound source-window provenance. CSV and
COMPLETE marker publish only after validation; handled failure removes owned
uncommitted outputs. An uncatchable crash may leave an owned lock/temp requiring
operator investigation, not blind deletion.

Rich is not required to have an interactive terminal; journal output is plain
when no TTY. events.jsonl/run_status.json remain the durable monitor, not terminal
frames. Monitor I/O failures are best effort and do not weaken data validation.

## Data/canonical catalog portability

Copy only authorized data bundles with their manifests and partition parts.
Only manifest-listed parts are consumed. Portable catalog helpers anchor search
paths; plain DuckDB clients must set file_search_path to the catalog directory.
DuckDB 2.x latest catalogs may be unreadable by 1.5.x clients; align engine
versions or use the separately verified compatibility catalog, never rewrite
canonical Parquet. Linux server preflight proves native import/read/write with
tiny in-memory Arrow buffers; full dataset integrity needs catalog validation on
the copied bundle. No data migration or catalog rebuild is done by preflight.