# Team handoff / GitHub readiness

## Install and verify

Use a 64-bit Python 3.11+ virtual environment. From a fresh checkout:

```console
python -m venv .venv
# Windows: .venv\Scripts\Activate.ps1
# Linux/macOS: source .venv/bin/activate
python -m pip install -e ".[dev,bgpkit]"
python -m pip check
python -m pytest -q
python -m ruff check .
python -m mypy src/dfoh
```

BGPKIT Python is optional for offline tests/catalog/query/enrichment. The Rust
CLI is an alternative, not an additional requirement. Tests block network and
exclude real MRT decoding by default. CI checks Windows/Linux and Python 3.11/3.12;
local results do not claim the remote matrix has run yet. At least 8GiB free disk
is required for guarded real-data work, plus estimated working space. No real
source data is necessary to run the offline tests.

Review verification on the development machine: the offline suite passed 207
tests (six opt-in real-MRT tests deselected), Ruff/mypy/compileall/pip-check passed,
and an installable wheel was built. All 1,569 pre-existing result files remained.
An initial config-validation test appended the historical pipeline.log before
that command was made side-effect-free; no data/manifests/checkpoints/catalog
were replaced or deleted. No production processing or data cleanup was run.

## Explicit workspace and paths

```console
dfoh --root /path/to/checkout config validate --config configs/default.yaml
dfoh --root /path/to/checkout catalog query --catalog data/dfoh_prototype.duckdb --sql "SELECT * FROM dataset_inventory"
```

On Windows use `C:/path/to/checkout` instead. `DFOH_ROOT` is an alternative. The
root option is a **global option before the subcommand**. Without it, historical
cwd-relative behavior is deliberately preserved. In Python,
`load_config(path, root=workspace)` anchors config and configured data paths.
Changing a root/config for an unfinished checkpoint changes its fingerprints;
do not silently relocate/resume in-progress work. Completed catalogs/data bundles
are relocatable, but legacy unfinished checkpoints remain workspace-bound.

New manifests may still retain absolute provenance; it is historical identity,
not a hard-coded developer directory. DFOH export resolves a relocated legacy
RIB manifest only by its exact `data/` suffix within the copied bundle and then
checks its contents/hash. It never searches by basename or rewrites originals.
Windows path separators in source provenance filenames are handled on Linux.

## Catalog inputs are configurable

The no-spec catalog builder supports the original core experiment layout. For
any team/date/directory and additional enrichment datasets, pass a JSON recipe:

```json
{"datasets": [{
  "name": "my_dataset",
  "manifest": "data/my-results/dataset_manifest.json",
  "path": "data/my-results/table.parquet",
  "key": "table",
  "source_type": "my_source",
  "date_start": "2024-04-15",
  "date_end": "2024-04-16",
  "parents": "raw_source"
}]}
```

Recipe paths are relative to the recipe file; data must remain inside the
catalog's data bundle. The COMPLETE manifest must have `outputs[key]` (or
`datasets[key]`) with SHA-256, row count and optional size. Example:

```console
dfoh catalog build --root /path/to/checkout --spec catalog-inputs.json --output data/team.duckdb
```

The builder refuses overwrite. It validates only published partition parts,
never globbing temporary/unlisted files. Copy the catalog **and referenced data**.
Read-only helpers root `file_search_path` at the catalog directory, so querying
works from another cwd. Third-party DuckDB clients must set that search path
explicitly. A database file alone contains views, not data.

## Historical experiment scripts

`scripts/run_real_30m.py` is a bounded reproduction helper, not an automatic
pipeline entry point. It requires explicit `--config`, `--output-directory`,
`--reuse-directory`, `--baseline`, `--rib-directory`, requires six sources and
refuses a preexisting candidate destination. Prefer the separately documented
two-pass CLI for candidate-only continuation; never blindly rerun completed work.
`scripts/compare_peeringdb_snapshots.py` now requires `--earlier`, `--later`,
`--evidence-directory`, and fresh `--output`; no dates/directories are implicit.
PowerShell watchers are optional Windows tools, not runtime requirements.

## Results, licensing, and what to push

All collected results/raw snapshots/checkpoints/catalogs stay on the local disk.
Raw/interim/processed directories and generated `data/*.duckdb` catalogs are
ignored by Git. Do **not** use `git add -f data` or indiscriminate cleanup commands.
Share approved data bundles separately with hashes/manifests and applicable
CAIDA AUA/citation terms. Ignoring files is not deleting them. The tiny synthetic
test fixtures and `.gitkeep` directory markers are source-controlled intentionally.

Keep all Python source (including newly added modules), tests, configs, scripts,
docs, dependency files and CI. The dated configs express supported reproducible
scopes, not obsolete duplicates. `prototype1.html` is the updated technical
handoff; the obsolete `prototype1.pdf` was explicitly removed at the owner's
request. Empty feature/ML packages
are reserved interfaces, not implemented classifiers. No project license was
invented: the owner must choose a license before promising reuse rights.

Review `git status --short`, `git diff --check`, `git diff --cached --stat` before
committing. There are many accumulated untracked source files from this work;
they must be reviewed/added, not just the files in the original Git index.
Never commit credentials, local environments/caches, raw licensed data or binary
generated catalogs. No commits, pushes, result migrations or data deletions are
performed by the readiness audit.

## Scope and limitations

Enrichments are separate snapshots/exports, not maliciousness labels. Leakage-safe
PeeringDB enforces internal generation before the observation cutoff, not just
the filename date. Missing metadata remains unknown/null. No IRR/RADb work is
included. Full DFOH ML/features, multi-day coverage and final classification are
not supplied. Resource extrema are sampled; checks cannot guarantee arbitrary
input validity or OS/disk/network success.