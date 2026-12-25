# dfoh-lite

The [novelty detection comparison](experiments/anomaly/README.md) evaluates
five detectors and Random Forest on the same 18,000 held-out rows, 647
observed links and two historical cases, with 24 and 27 features.

The [link vote and incident replay](experiments/link_votes/README.md) applies
the frozen classifier to 647 observed candidates, audits incomplete rows and
compares two documented events with archived RRC00 updates.

The [main Random Forest experiment](experiments/main27/README.md) includes
two compressed 27-feature datasets, a trained model and held-out predictions.
You can replay the experiment without downloading the raw BGP archives.

For the **27-feature export**, see [the offline walkthrough](docs/FULL_FEATURES.md).
`dfoh export-ml-full` extends the existing 18 topology values with three path
scores, five peering distances and one bidirectionality flag per link and path.

Ubuntu 26.04/systemd deployment (recommended isolated Python 3.12): see [SERVER_DEPLOYMENT.md](docs/SERVER_DEPLOYMENT.md),
`configs/server.yaml`, and `scripts/server_preflight.py`. Installation/preflight
does not start production processing. The optional `DFOH_DATA_ROOT` absolute
directory overrides raw/interim/processed paths only when explicitly set; keep
it unchanged for checkpoint resume. `python -m dfoh.deployment` provides a Linux
single-worker lock and graceful service signals for explicitly selected stages.

Historical BGP new-link candidates and separate, dated DFOH-style handoffs.
For installation, path-independent team use,
portable catalog recipes, GitHub inclusion rules and current limitations, start
with [the team handoff guide](docs/TEAM_HANDOFF.md).

```console
python -m pip install -e ".[dev,bgpkit]"
dfoh --root /path/to/checkout config validate --config configs/default.yaml
```

No production datasets are distributed with the source checkout. Your local
results are preserved and ignored by Git; share approved data bundles separately.
All real-data processing is explicit, never performed by installation or tests.

## Run observability

## Historical PeeringDB ingestion only

The selected CAIDA v2 archive snapshot is
`https://data.caida.org/datasets/peeringdb-v2/2024/04/peeringdb_2_dump_2024_04_15.json`.
It is uncompressed JSON, verified against the archive's `md5.md5` and local
SHA-256; raw provenance and public-AUA/citation metadata are retained alongside
it. Cite “The CAIDA UCSD PeeringDB Dataset, 2024-04-15” and report resulting
publications to CAIDA. The filename date matches the target, but endpoint
generation timestamps are late April 15 and therefore **after** this experiment's
00:00-00:30 observations. Do not treat this as a pre-observation feature snapshot.

`dfoh.ingestion.peeringdb.ingest_peeringdb` incrementally reads inspected endpoint
`.data` arrays using ijson, never a second decoded JSON copy. It publishes only
networks, network-IX memberships, network-facility memberships, exchanges and
facilities under `data/processed/peeringdb/2024-04-15/`. Source IDs and membership
IDs are retained; invalid/nonpublic ASNs are rejected, duplicate IDs skipped and
reported. Public-ASN orphan memberships are retained and reported, not silently
invented or joined by names. Network country is null because source `net` objects
have no country field; it is not inferred from organization geography. The five
Parquet-backed catalog views preserve relative paths. No candidate enrichment,
similarity computation, contact-data export or IRR/RADb ingestion is performed.

## Dated customer-cone ingestion

`dfoh.ingestion.customer_cones.ingest_customer_cones` accepts the verified
2024-04-01 CAIDA serial-1 `20240401.ppdc-ases.txt.bz2` raw source. Its inspected
header is `# inferred clique:` / `# total size: 76644`; each whitespace-separated
row starts with an ASN and then its cone members. Counts are unique valid listed
members, including the leading ASN when it is explicitly repeated in membership
(as in this snapshot). Membership is not stored. Private/reserved/invalid members
and duplicate member tokens are excluded and counted; duplicate provider rows
are reported/skipped. Missing providers are not synthesized as zero-size cones.
Parsing retains one row's members and a bounded provider-key set; oversized input
fails closed. Parquet is atomically published and validated, quality is written,
then the COMPLETE dataset manifest is the final publication marker.
Outputs are under `data/processed/customer-cones/2024-04-01/`.
The portable catalog exposes `customer_cones` and includes its inventory/lineage
metadata without modifying candidate records or calculating features.

## Portable views-only DuckDB catalog

```console
dfoh catalog build --output data/dfoh_prototype.duckdb
dfoh catalog validate --catalog data/dfoh_prototype.duckdb
dfoh catalog query --catalog data/dfoh_prototype.duckdb --sql "SELECT * FROM dataset_inventory"
```

Build reads/validates manifests, checksums, partition parts, footer schemas and
counts, and creates views only; it refuses to replace an existing catalog.
Validate/query open the catalog read-only. Copy the repository's `data` layout
(catalog **and referenced Parquet/partition manifests**), not only the DuckDB file.
Stored paths are POSIX-style relative to the catalog directory; helpers set the
connection-local `file_search_path` so they work from any current directory.
Direct Python use from any directory:

```python
from pathlib import Path
import duckdb
catalog = Path("/copied/repository/data/dfoh_prototype.duckdb").resolve()
connection = duckdb.connect(str(catalog), read_only=True)
connection.execute("SET file_search_path=?", [str(catalog.parent)])
print(connection.sql("SELECT count(*) FROM rib_edges").fetchall())
```

Do not assume raw DuckDB resolves paths relative to its database automatically.
The metadata views `dataset_inventory`, `dataset_lineage`, and `dataset_quality`
contain portable paths, hashes, snapshot/window bounds (end exclusive for update
windows), publication state and validation scope; no absolute historical source
paths or full manifests are copied into catalog definitions. Quality indicates
checksum/footer validation, not a new semantic re-audit or attack classifier.

Five example queries (use `dfoh catalog query --catalog ... --sql "..."`):

```sql
-- Strongest RIB edges
SELECT * FROM rib_edges ORDER BY observation_count DESC LIMIT 10;
-- Longest/frequent normalized paths
SELECT as_path, origin_asn, observation_count FROM rib_paths
ORDER BY len(as_path) DESC, observation_count DESC LIMIT 10;
-- Recurring 30-minute candidates
SELECT * FROM dfoh_new_edges_30m WHERE recurrence_status='repeated_within_30m'
ORDER BY observation_count DESC LIMIT 10;
-- Origin-adjacent candidate evidence
SELECT * FROM dfoh_new_edge_evidence_30m WHERE candidate_at_origin LIMIT 10;
-- Full evidence for a selected normalized candidate (replace the example ASNs)
SELECT * FROM dfoh_new_edge_evidence_30m WHERE asn_low=123 AND asn_high=456
ORDER BY event_time, source_file;
```

## Candidate-only two-pass continuation

`dfoh detect candidates-two-pass` accepts the same explicit baseline, compact RIB
manifest/edges, detailed update routes/edges, output-directory and config options
as `candidates-with-rib`. Add `--dry-run` to read input footers and estimate disk
without candidate execution or output creation. No update parsing is invoked.
Pass 1 persists unique unseen keys; pass 2 exports matched evidence per input
part with checksum checkpoints, then derives thresholded summaries and published
partitioned `candidate_paths`. Evidence multiplicity and canonical schemas remain
unchanged. Publication uses `candidate_manifest.json` only after all outputs
validate; failure/cancellation retains `.candidate-stage` for same-command resume.
Use a fresh output directory, not the old blocked command's directory.

Planning uses actual compressed input sizes and one-update output scaling:
8GiB reserve plus max(64MiB, 4 times projected output plus one-part headroom).
This is an estimate, not guaranteed future output size. DuckDB remains 512MB,
one thread, with spill capped at min(4GB, current free minus reserve/headroom).
Disk is checked before each output part and Arrow export batch. Only candidate
keys, matched evidence parts and a key-sized summary are staged, never a full
update occurrence copy. Successful publication removes owned staging/spill.
The companion known_topology manifest remains compatible with DFOH export.

## DFOH-style new-edge export (no classification)

`dfoh export-dfoh --candidate-directory <completed-candidates> --update-routes
<detailed-routes> --update-edges <detailed-edges> --checkpoint <stage_state.json>
--output-directory <new-export-directory>` exports the completed real-one-update
handoff (66 edges, 720 retained evidence rows). It validates handoff/checkpoint
hashes and support counts before writing separate `dfoh_new_edges.parquet`,
`dfoh_new_edge_evidence.parquet` and a final `dfoh_export_manifest.json` success
marker. Existing outputs are never overwritten. No source ingestion occurs.
Directed endpoints are checked against detailed edges and path hops; peer IP is
recovered from matching detailed routes. When identical canonical observations
have multiple source IPs, the exact source-route IP multiset is retained per
candidate hop; individual identical-row identity cannot be reconstructed.
Nullable source values stay nullable; mismatched multiplicities fail rather than
choosing invented values or multiplying observations through a Cartesian join.
Repeated evidence observations remain repeated. Snapshot dates and fingerprints
are attached to every exported edge. Recurrence/classification are explicitly
`not_evaluated`; no labels, attackers, victims or hijack conclusions are added.
The export manifest provides schemas, hashes, recovery counts and a readiness
table: directly READY fields, DERIVED endpoints/IP, NOT_EVALUATED recurrence and
classification, MISSING customer cone/PeeringDB/IRR-RADb/multi-day evidence.

## Update candidates with compact RIB topology

`dfoh detect candidates-with-rib --baseline <baseline_edges.parquet> --rib-edges
<compact/edges.parquet> --rib-manifest <compact/dataset_manifest.json>
--update-routes <routes-file-or-published-directory> --update-edges
<observed-edges-file-or-published-directory> --output-directory <new-directory>
--config <update-config.yaml>` uses existing local inputs only. It never invokes
RIB parsing, update parsing, or compact merging. Use a separate output directory.
Detailed update sources must have archive names `updates.YYYYMMDD.HHMM.gz`, lie
within the configured update interval, and have matching observation evidence.
Mixed RIB/detail inputs are rejected rather than silently included.

The known-topology union is written to `known_topology.parquet`, with normalized
ASN keys, CAIDA/RIB membership flags and RIB aggregate metrics. CAIDA-only rows
have zero/false RIB metrics; overlapping rows retain both flags. Candidates are
update edges absent from this entire union. Candidate/evidence schemas and
threshold/origin-adjacency semantics remain unchanged; full path evidence comes
only from detailed update routes. `known_topology.manifest.json` records input
and output checksums and the compact RIB manifest identity. The older
`detect candidates` command remains CAIDA-only.

Compact input must match its COMPLETE dataset manifest and publication marker,
SHA-256, byte size, row count, schema and normalized unique keys before exports.
The union and candidate queries use the existing bounded DuckDB connection:
512MB, one thread, 4GB spill and an 8GiB free-disk reserve plus output headroom.

## Validation and maintenance

Install the declared runtime, test/type/lint, and optional Python parser dependencies
with `python -m pip install -e ".[dev,bgpkit]"`. Check the active environment with
`python -m pip check`. The Rust BGPKIT executable is an alternative, not required
when `parser.backend` is `python` (or `auto` resolves to Python).

```console
python -m compileall -q src tests
python -m pytest -q
python -m ruff check .
python -m mypy src/dfoh
```

Normal pytest runs are offline and exclude opt-in real MRT decoding. All shipped
YAML files are validated by tests; duplicate mapping keys are rejected rather
than silently overwritten. Keep a run's original config unchanged for resume.
Completed compact resume requires matching publication/manifest/quality metadata
and verified final outputs; a missing publication is not silently trusted.
Do not remove raw sources, manifests, or checkpoint-referenced parts as “old”
files. The default, one-update, and thirty-minute configs describe distinct
supported scopes, not deprecated duplicates. Passing these checks reduces risk
but cannot guarantee arbitrary source data, disk capacity, or OS operations.

## Opt-in compact RIB processing

Successful compact runs default to:

```yaml
rib_compact:
  cleanup_parts_after_success: true
```

Cleanup starts only after final output schema/row-count/size/checksum validation,
atomic publication, `dataset_manifest.json` and `quality_report.json` writes,
and a durable `completed.json` checkpoint summary marking the run `COMPLETE`.
It deletes only that source's owned staging directory (including batch parts and
old checkpoint), merge profiles/temporary files, and the compact spill directory.
Raw sources/manifests, final outputs/manifests/reports, monitoring files, the small
resume request, and completed summary are preserved. Cleanup failures become
warnings in events and the quality report; correct final data remains complete.
Failed, cancelled, low-disk, and failed-validation attempts retain batch parts.
Resume after failure reuses those parts; resume after successful completion
validates final outputs and returns without parsing or merging, retrying cleanup
if necessary. Set the option to `false` before starting a diagnostic run to keep
its parts. Do not change the original configuration during resume.

```console
dfoh parse rib-compact data/raw/ripe-ris/rrc00/2024-04-15/bview.20240415.0000.gz --config configs/smoke-30m.yaml --max-elements 1000000
dfoh resume --run-id <original-run-id> --config <original-config>
```

This separate mode treats its local source as RIB only, uses 10,000-element
batches, and defaults to a one-million-element cap. Detailed processing and
update outputs remain unchanged. Use a separate run ID for compact work.
It retains edge aggregates (including peer sets needed for exact cross-batch
distinct counts), path aggregates, and at most 100 rejection examples per reason
across the source; all rejection counts remain in the checkpoint/report.
No clean route or edge-occurrence files are written. Final outputs live under
`<processed>/<date>/<run-id>/rib_compact/`; `_compact.json` is the publication
marker. Checkpoint parts live under the analogous interim directory and preserve
source/config/schema identity and cancellation recovery.
DuckDB merges use 512MB memory, one thread, and at most 4GB spill; merging requires
the spill budget in addition to an 8GiB free-disk reserve. An exhausted limit
fails safely and preserves batch checkpoints. Sample results are not a reliable
full-RIB size prediction: unique paths/edges need not grow linearly.

## Durable MRT source resume

Checkpoint JSON writers use unique same-directory temporary files, flush/fsync
and close before atomic replacement, serialize writers per path within a process,
and reopen the result for JSON validation. Windows errors 5/32/33 alone receive
up to eight attempts with exponential jittered backoff (at most five seconds of
retry budget). The previous checkpoint is never removed first. Cleanup removes
only the writer's own temporary; unknown orphan temps may belong to another
process and are not swept. Separate worker processes must not share a run ID.
Persistent failure records the checkpoint path and Windows code in monitoring
and best-effort `checkpoint_failure.json`, without publishing unfinished data.
Resume displays the durable global committed batch/offset and next resumable
batch. During skip/replay it shows the committed target explicitly and suppresses
processing throughput; throughput afterwards counts only newly processed work.

Parsing keeps private batch parts and one `checkpoint.json` per source under
`<paths.interim>/<date>/<run-id>/source_batches/<source-path-sha256>/`.
Each ledger records source/config/schema identity, batch size, committed element
offset, output-part paths/rows/sizes/checksums, accumulated metrics, and status.
Parts are closed, validated, synced and renamed before the synced atomic ledger
update; commit monitoring follows the ledger update. Ctrl+C preserves committed
work. Unreferenced files after a crash are uncommitted and may be regenerated.

```console
dfoh resume --run-id rrc00-2024-04-15-v1 --config configs/default.yaml
```

Use the original configuration (the default config option may be omitted).
Resume completes the saved MRT parse/normalization source set only: it does not
download, run candidates, or automatically continue other pipeline stages.
BGPKIT decoding restarts; committed elements are skipped before record conversion
and transformation. Committed staging parts are verified and never rewritten.
Final outputs retain their existing schemas and storage layout and are published
only once all sources complete. Staging parts remain available for recovery and
require extra disk space, including in persisted-MRT mode. Resume rejects source,
configuration, schema, backend, or batch-size changes and missing/corrupt committed
parts without overwriting them. For corruption, restore the exact committed bytes
from backup or start a fresh run ID; there is no silent rollback or data repair.

CLI processing commands show a single Rich run display. Best-effort monitoring
files live at `<paths.processed>/<detection-date>/<run-id>/events.jsonl` and
`run_status.json`; they are not checkpoints or dataset publication markers.
Read the latest snapshot without resuming processing:

```console
dfoh status --run-id rrc00-2024-04-15-v1
dfoh status --run-id rrc00-2024-04-15-v1 --config configs/default.yaml
```

Display refreshes are limited to once per second; atomic status replacements
occur at most every five seconds, plus part commits and terminal outcomes.
Ctrl+C records `CANCELLED` and leaves existing writer cleanup/publication rules
unchanged. A hard crash leaves the last snapshot (possibly `RUNNING`): check its
`updated_at`, which is not proof that a process is still alive. Reusing a run ID
appends events and replaces its latest snapshot. Unknown totals have no percent
or ETA. Counters and throughput are stage-local; generated bytes count committed
Parquet files during this invocation, including replayed parts, not temporary
buffers or a recursive inventory. Monitoring errors are suppressed; unavailable
storage can therefore leave a stale or absent snapshot. No real RIB is needed
for `python -m pytest tests/test_run_monitor.py`.

Watch a compact RIB run interactively from the repository root:

```powershell
.\watch-rib.ps1
.\watch-rib.ps1 -RunId <run-id>
.\watch-rib.ps1 -RunDirectory <path>
```

The watcher discovers runs under `data/processed/rib-compact-full/`, selects a
single running run automatically, and refreshes its read-only display every two
seconds. Press Ctrl+C to stop watching.

# dfoh-lite

## 1. Project purpose

Historical data-pipeline prototype inspired by **DFOH: A System to Detect
Forged-Origin BGP Hijacks**. It hands reproducible typed datasets to the graph,
feature, attack-generation and ML teams. The offline classifier is a separate experiment.

## 2. What forged-origin hijacks are

A forged-origin announcement can retain the victim ASN as the apparent origin
while inserting an attacker immediately before it. An adjacency absent from a
baseline is evidence to investigate, not proof of attack. Legitimate changes
and incomplete visibility also produce previously unobserved adjacencies.

## 3. Prototype scope

One historical UTC day, RRC00 by default, IPv4 prefix observations, one preceding
monthly CAIDA serial-1 snapshot, one RIB at/immediately before the interval, and
288 five-minute updates for a full day. Dates, collector, filenames, URLs, and
storage paths are configurable. Same-day partial intervals are also supported.

## 4. What the pipeline does

```
CAIDA inferred baseline + RRC00 RIB/updates
  -> parser-independent records -> clean AS paths
  -> repeated directed adjacencies + undirected identities
  -> baseline anti-join -> new-link candidates + supporting paths
```

Downloads stream to `.part`, flush/fsync, undergo decompression integrity checks
and SHA-256 hashing before atomic rename. Source manifests record original URL,
relative local path, bytes, checksum, UTC download timestamp, and HTTP status.
Transient HTTP 429/500/502/503/504 and connection failures get bounded exponential
retries; permanent 4xx do not. Invalid existing files fail unless
`--force-download` is supplied. Complete coverage is required unless
`sources.ripe_ris.allow_incomplete_coverage: true` is explicitly configured.

## 5. What the pipeline does not do

The [optional feature stage](docs/FULL_FEATURES.md) combines the topology
measurements with AS-path scores, PeeringDB, AS organizations, RADb and
customer cones. The main classifier uses offline simulated examples.
Multi-collector monitoring, RPKI validation and live incident confirmation
remain outside this stage.

## 6. Data sources

- CAIDA serial-1: https://data.caida.org/datasets/as-relationships/serial-1/
- RIPE RIS archive: https://data.ris.ripe.net/rrc00/
- MRT decoding: BGPKIT Python bindings or CLI; no custom binary parser.

**CAIDA topology is inferred and incomplete, not ground truth. One RRC00
collector has limited visibility. A new edge is not automatically a hijack.
The MVP does not reproduce DFOH paper accuracy.** Source data files are not
included in Git; only tiny, explicitly synthetic fixtures are committed.

## 7. Data-use and citation notes

Check CAIDA's AS Relationships terms/citation guidance and RIPE NCC RIS data-use
policies before redistribution. Cite the specific CAIDA snapshot, RIPE RIS
collector/interval, BGPKIT, and DFOH paper in derived work. Manifests identify
sources, not redistribution rights. Do not call candidates validated incidents.

## 8. Installation

Python 3.11+ (64-bit); Python 3.12 is tested on Windows. From repository root:

```powershell
py -3.12 -m venv .venv
& .\.venv\Scripts\python.exe -m pip install -e ".[dev]"
& .\.venv\Scripts\python.exe -m dfoh.cli config validate --config configs/default.yaml
```

On POSIX use `python -m venv .venv`, activate `.venv/bin/activate`, then
`python -m pip install -e '.[dev]'`. `requirements.txt` lists runtime dependencies.
Editable installation creates `dfoh`. `tzdata` supplies Arrow's timezone database
on Windows. DuckDB performs local spillable aggregation, without a server.

## 9. BGPKIT installation/configuration

Preferred binding (actual package name: `pybgpkit-parser`):

```powershell
& .\.venv\Scripts\python.exe -m pip install -e ".[bgpkit]"
```

Alternatively install Rust and run `cargo install bgpkit-parser --features cli`.
Set `parser.backend: cli` and `parser.bgpkit_command` to its executable name or
absolute path. The adapter invokes `[executable, --json, local_file]` without a
shell, streaming JSON Elems. `auto` prefers Python and falls back to CLI.

The two backends do **not** produce identical JSON, and the adapter normalizes
both. Upstream Rust v0.24.0 renames the element type to `type` with lowercase
values (`announce`/`withdraw`) and serializes `as_path` as a JSON array, while
`pybgpkit-parser` reports `elem_type` as `A`/`W` and `as_path` as a
space-separated string. The adapter accepts both and produces identical
normalized records; AS sets and confederations keep explicit markers so the
AS-path policy still rejects them.

Verified against the installed `pybgpkit-parser` 0.24.0 on a real RIPE RIS
update file (`updates.20240415.0000.gz`, 441,125 elements: 387,897
announcements, 53,228 withdrawals). `Parser(url=...)` and `Elem.to_dict()` are
the published API and behave as documented here. A missing parser fails before
full-run downloading. Adapter tests mock external backend boundaries; no real
MRT decoder is needed for normal tests. `jsonl` is an explicit fixture
backend, rejected by production `run`, never a silent fallback.

## 10. Configuration

See `configs/default.yaml`: 2024-04-15, CAIDA 2024-04-01, RRC00, midnight RIB,
exclusive next-midnight updates. UTC awareness, five-minute alignment, safe
filenames, HTTPS, interval/date consistency, collector format, family, and
preceding snapshot are validated. RIB must be no later than start and within
eight hours. Each RIS filename determines its archive month; `month` is descriptive.
Relative storage paths resolve against the working directory.

CLI date override adjusts run ID, interval, RIB, month, and same-month first-day
CAIDA name. Edit YAML when choosing another snapshot/RIB. Every command accepts
`--config`, `--detection-date`, `--collector`, `--force-download`,
`--parser-backend`, and `--log-level`.

AS sets/confederations always reject; unsupported disabling fails clearly.
Consecutive prepends collapse by default; nonconsecutive repeats reject as loops.
Private/special ASN policy uses named constants. Single-AS routes are retained
with `insufficient_asns_for_edge` and emit no edge.

## 11. Running individual stages

After activating the virtual environment, from repository root:

```text
dfoh config validate --config configs/default.yaml
dfoh source list --config configs/default.yaml
dfoh download caida --config configs/default.yaml
dfoh download ris --config configs/default.yaml
dfoh parse caida --config configs/default.yaml
dfoh parse ris --config configs/default.yaml
dfoh preprocess routes --config configs/default.yaml
dfoh build edges --config configs/default.yaml
dfoh detect candidates --config configs/default.yaml
dfoh report --config configs/default.yaml
dfoh validate outputs --config configs/default.yaml
```

`python -m dfoh.cli ...` is equivalent. Failed commands return nonzero.
`report` finalizes manifests after individual stages.

### 11.1 Persistent update store: download, reuse, and refresh

Use the existing verified downloader and store, not a temporary directory:

```powershell
dfoh download update --config configs/real-one-update.yaml
dfoh parse updates --config configs/real-one-update.yaml
dfoh preprocess routes --config configs/real-one-update.yaml
dfoh build edges --config configs/real-one-update.yaml
```

The download command synchronizes every five-minute update in the configured
`[updates_start, updates_end)` interval. RIPE filenames use **`updates.`** (plural).
The single-update configuration stores the input permanently at
`data/raw/ripe-ris/rrc00/2024-04-15/updates.20240415.0000.gz`, with provenance in
that directory's `manifest.json`. Set `paths.raw` to an absolute durable volume
in a deployed environment. Do not delete this directory during test cleanup;
raw data is gitignored, not disposable.

Repeated invocations reuse files only after checking URL identity, size,
SHA-256, and compression integrity. Missing files are downloaded with retries
and atomic `.part` publication. Corrupt/unverified files fail explicitly; use
`--force-download` only when an intentional replacement is needed. Historical
files are immutable cache entries: no network request is made for valid entries.

`parse updates` requires only those verified updates, not CAIDA or a RIB. It
writes `mrt_records.parquet`; the next two commands write `routes_clean.parquet`,
`rejected_paths.parquet`, and `observed_edges.parquet` under the configured
interim directory and detection date. Checkpoints reuse unchanged outputs and
recompute when configuration or source hashes change. This is an update-only
handoff, not candidate detection or a complete baseline-backed pipeline report.
Use `dfoh run` with CAIDA and a RIB for the full manifest-backed team handoff.

For fresh batches, explicitly configure the next completed UTC interval/day
and a distinct run ID/output namespace, then invoke the same commands. An
external scheduler can run them in order (stop on any nonzero exit status).
There is no background polling service or silent "latest" date substitution.
For a full closed day, `--detection-date YYYY-MM-DD` selects all 288 updates;
never point it at an unfinished day unless missing coverage is intentional.
Keep previously downloaded days in the raw store and publish validated versioned
Parquet outputs, not changing raw files, to downstream teams. Do not concurrently
write the same output namespace.

Real parser tests can reuse the store without downloading:

```powershell
$env:DFOH_REAL_MRT_FILE = (Resolve-Path 'data/raw/ripe-ris/rrc00/2024-04-15/updates.20240415.0000.gz').Path
pytest -m real_mrt
```

### 11.2 Inspecting parser output counts

`inspect-mrt` decodes one **existing local** MRT file and reports what the
parser produced. It never downloads, never loads a CAIDA baseline, and never
produces candidates; the counts describe that single file only.

```text
dfoh inspect-mrt <local-mrt-file> --record-type update \
  --config configs/real-one-update.yaml --parser-backend python --output text
```

The reported counts are:

| Count | Meaning |
|---|---|
| `records` | BGPKIT per-prefix elements, not MRT binary envelopes |
| `announcements` | elements with an AS path |
| `withdrawals` | elements that withdraw a prefix |
| `accepted_paths` | announcements kept after AS-path policy |
| `rejected_paths` | announcements dropped by the AS-path policy |
| `rejection_counts_by_reason` | rejection count per policy reason |
| `observed_edges` | directed adjacency occurrences among accepted paths |

`--output json` (the default) prints the same numbers as a JSON object with a
nested `counts` block; `--output text` prints one line per count. The flat
keys are also present at the top level for scripted use. `--max-records N`
limits decoding to the first `N` elements and sets `limited: true`; a limited
run is partial evidence, not proof of complete-file decoding.

### Monitoring long-running commands

New pipeline outputs for `routes_clean`, `rejected_paths`, and `observed_edges`
are directories: `<dataset>/<source MRT filename>/part-00000000.parquet`.
Each part contains at most `min(parser.batch_rows, 100000)` rows and is validated
before atomic rename. `_dataset.json` is committed only when the dataset is
complete, listing its parts, row counts, and checksums. Interrupted datasets
retain completed parts but have no publication manifest; replay reuses identical
validated parts without rewriting them. A completed checkpoint avoids replay.
Readers must require the publication manifest rather than glob unfinished
directories. Legacy single-file inputs remain supported. Raw datasets and
candidate SQL are unchanged; checkpoint hashes and final manifests cover the
published part files. Publication is per dataset, not a multi-dataset transaction.

Candidate detection resolves only manifest-listed route/edge parts (or legacy
files). DuckDB uses `memory_limit='512MB'`, `threads=1`, a unique per-invocation
spill directory, and `max_temp_directory_size='4GB'`. Preflight reserves 8 GiB
of free space plus the spill budget and conservative evidence-output headroom;
exports check free disk before each batch. If the installed DuckDB cannot enforce
the spill cap, spilling is disabled rather than permitting unbounded disk use.
The connection closes before its spill directory is removed, on success or failure.
The reserve assumes no unrelated process consumes the reserved disk concurrently.

`parser.persist_mrt_records` defaults to `true` for debugging/replay. Set it to
`false` to normalize parser elements directly into the same batched clean-route
and rejection outputs, without creating `mrt_records.parquet`. `parse ris` (or
`parse updates`) then performs parsing and normalization together; the subsequent
`preprocess routes` command verifies/reuses that checkpoint. Direct checkpoints
fingerprint raw sources and both outputs using the same configuration/hash/schema
reuse rules. Manifests retain the logical `raw_ris -> mrt_records -> routes`
lineage through an explicit nonpersisted intermediate with source checksums.
An older MRT artifact already on disk is not deleted or published in direct mode.

CLI stage commands append to `pipeline.log` in the configured processed/date
folder, while also logging to the console. Logs rotate at 10 MiB with five
backups. Every line includes UTC time, severity, process ID, run ID, command,
and logger name. Caught failures include Python tracebacks.

For the 30-minute smoke run, monitor from a second PowerShell terminal:

```powershell
Get-Content -LiteralPath 'data/processed/smoke-30m/2024-04-15/pipeline.log' -Tail 30 -Wait
```

`event=start`, `event=complete`, and `event=failed` identify stage lifecycle.
`event=progress` reports rows read/written (normalization also reports accepted,
rejected, and filtered counts). Every 30 seconds `event=heartbeat` reports
elapsed wall time, cumulative process CPU seconds, and output/temporary file
sizes, including while hashing or validating. A heartbeat proves process
liveness, not row progress; output buffering can delay visible file growth.
No completion event after the last heartbeat can indicate external termination
or a native crash, which Python cannot reliably catch. Use the logged PID to
check `Get-Process -Id <PID>`. Do not start concurrent writers for the same run.
Restarting uses completed validated checkpoints; incomplete stages restart,
not resume midway through a temporary Parquet file.

## 12. Running the complete pipeline

```powershell
& .\.venv\Scripts\python.exe -m dfoh.cli run --config configs/default.yaml
```

**This downloads real data.** It is not run automatically during testing.
Plan for roughly **1–10 GB compressed raw data**, with substantially more derived
and temporary storage (reserve 30–100 GB initially). This is a planning range,
not a measured inventory: sizes vary greatly. Inspect archive listings before
running. `source list` lists URLs without downloading.

## 13. Output datasets and schemas

Parquet uses Zstandard and explicit Arrow schema version `1.0.0`.
Authoritative columns/types/nullability: `src/dfoh/preprocessing/schemas.py`.
ASNs are uint32, normalized keys satisfy `asn_low < asn_high`, dates are date32,
times are timestamp[us, UTC], paths are list<uint32>. Mandatory fields are
non-null; peer metadata may be null.

| Directory (date suffix) | Dataset | Contract |
|---|---|---|
| interim/YYYY-MM-DD | caida_relationships.parquet | deduplicated relationships with source hash |
| processed/YYYY-MM-DD | baseline_edges.parquet | one inferred normalized edge, relationship evidence retained |
| interim/YYYY-MM-DD | mrt_records.parquet | parser-independent attributes and source hash |
| interim/YYYY-MM-DD | routes_clean.parquet | IPv4 events, clean paths, origin, flags, path ID |
| interim/YYYY-MM-DD | rejected_paths.parquet | raw path, rejection reason, source event |
| interim/YYYY-MM-DD | observed_edges.parquet | every directed occurrence, hop index, origin adjacency |
| processed/YYYY-MM-DD | new_link_candidates.parquet | baseline anti-join, counts, time bounds, direction flags, provenance |
| processed/YYYY-MM-DD | candidate_paths.parquet | supporting paths per candidate occurrence/source |
| processed/YYYY-MM-DD | quality_report.json | coverage, counts, warnings, status and timing |
| processed/YYYY-MM-DD | dataset_manifest.json | relative paths, hashes, bytes, rows, versions, lineage, times |

Sources live under `raw/caida/SNAPSHOT/` and
`raw/ripe-ris/COLLECTOR/DETECTION-DAY/`, each with `manifest.json`.
Interim also contains inventory, coverage, stage state, and CAIDA quality JSON.
Malformed CAIDA rows are reported; equivalent duplicates retain first evidence
in source order. Conflicting relationships (including reversed provider/customer)
fail, retaining both rows in `caida_quality.json`; no new baseline is published.

Path ID is SHA-256 of UTF-8 compact JSON with no extra whitespace:
`[collector, peer_asn_or_null, canonical_prefix, utc_iso_microseconds_Z, [ASNs]]`.
Withdrawals have null path/origin/ID and emit no edges. Repeated observations are
retained. `unique_path_count` counts distinct normalized AS-path sequences via
`path_sequence_id`; `min_unique_paths` applies to that route diversity, not to
observation IDs. `unique_observation_count` counts distinct `observation_id`
values (identical events can share an ID), while `observation_count` retains
repeated edge occurrences. Quality `unique_accepted_paths` likewise counts
distinct normalized ASN sequences.

Thresholds apply after baseline exclusion. Origin-only mode filters evidence
before aggregation. Null peers do not contribute to unique-peer counts.
Bidirectionality means both AS-path-order directions seen in this collector
batch, not Internet-level bidirectionality. RIB evidence contributes candidates;
entry timestamps may precede the detection day and are preserved. Out-of-interval
updates are filtered and counted.

Graph loaders in `dfoh.graph.contracts`: `load_baseline_edges`,
`load_observed_edges`, `load_candidate_edges`, `load_candidate_paths` return
validated Arrow tables. `dfoh.attacks.contracts` exposes a synthetic schema and
safety validator, not an attack generator.

## 14. Example DuckDB queries

```sql
SELECT *
FROM read_parquet('data/processed/2024-04-15/new_link_candidates.parquet')
ORDER BY observation_count DESC LIMIT 20;

SELECT asn_low, asn_high, observation_count, unique_prefix_count, unique_peer_count
FROM read_parquet('data/processed/2024-04-15/new_link_candidates.parquet')
WHERE origin_adjacent_count > 0
ORDER BY origin_adjacent_count DESC;
```

Use `duckdb.connect().sql(query)` in Python; no external database is needed.

## 15. Testing

Normal tests forbid network access and use synthetic CAIDA/JSONL fixtures.
Integration runs all local transformations twice, checking candidate evidence,
report counts, manifests, and checkpoint reuse.

```text
python -m ruff check .
python -m ruff format --check .
python -m mypy src/dfoh
python -m pytest -q
python -m pytest --cov=src/dfoh --cov-report=term-missing
python -m dfoh.cli config validate --config configs/default.yaml
```

### 15.1 Opt-in real-MRT tests

Tests that decode genuine MRT bytes with the installed BGPKIT parser are
marked `real_mrt` and are **deselected by default**, so a normal `pytest -q`
run stays fully offline. Run them explicitly:

```text
python -m pytest -m real_mrt
```

By default these tests decode the committed minimal fixture
`tests/fixtures/mrt_minimal.mrt` (203 bytes, three BGP4MP_MESSAGE records) and
never touch the network. Point them at a real archive instead with:

```powershell
$env:DFOH_REAL_MRT_FILE = "data/raw/ripe-ris/rrc00/2024-04-15/updates.20240415.0000.gz"
python -m pytest -m real_mrt
```

The fixture is regenerated by `python tests/fixtures/make_mrt_fixture.py`. That
script is a test-only *writer*; the production pipeline always delegates
decoding to BGPKIT and never encodes MRT itself.

If the parser or the fixture is unavailable, these tests **skip** with an
actionable message naming the exact remedy, for example
`pip install -e ".[bgpkit]"` or `DFOH_REAL_MRT_FILE=...`. They never fail
because an optional dependency is missing.

## 16. Reproducibility

Stage state stores validated configuration, pipeline/schema versions, parent
checksums, output checksums, and metrics. Reuse requires matching state and
readable expected schemas. Derived corruption triggers recomputation; raw
corruption requires explicit force. Outputs write to `.parquet.tmp`, close,
validate, then atomically replace. Failed full runs write sanitized failed-run
reports. Publication is atomic per file, not across the directory. Reports and
manifests contain execution timestamps; reused Parquet remains unchanged.
Pin Python dependencies (`pip freeze`) alongside experiment configuration for
cross-machine byte-level reproducibility. Avoid concurrent writers to one day.

## 17. Known limitations

- CAIDA inference and one collector miss legitimate links: candidates are not labels.
- BGPKIT is external. The adapter is verified against the installed
  `pybgpkit-parser` 0.24.0 on real RIPE RIS bytes, but the Rust CLI backend
  was verified by source inspection only, because no CLI binary is installed
  here. Elem attributes depend on the installed parser version.
- IPv4 prefix filtering cannot recover SAFI metadata absent from BGPKIT Elems;
  use standard RIS unicast archives, not arbitrary MRT feeds.
- The CAIDA monthly edge map is in memory; MRT/routes/edges are batched.
  DuckDB can spill large intermediate joins and needs free disk space.
- Verification/checksum/schema scans trade speed for integrity.
- Reserved policy covers the required special ASNs/private ranges, not a live
  IANA allocation/registration lookup.
- No multi-process locking or global output transaction.

## 18. Roadmap

Broader source metadata, optional registration/validation inputs, longer history
and multiple collectors. Real-MRT compatibility checks are now available as
opt-in tests and as the `inspect-mrt` count procedure; sustained full-day
throughput measurement is still open. Downstream teams should consume versioned
contracts rather than raw MRT.
