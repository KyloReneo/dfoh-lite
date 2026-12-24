# Ubuntu server baseline v1

## Scope and reproducibility

Validated 2026-12-24. Processing source: `f0b0b97ce61a52c3fcd3720cfc670759fd93b40a`
(`main`, equal to locally recorded `origin/main` before this report).
Run: `rrc00-2024-04-15-server-30m-v1`, `configs/server.yaml`,
`DFOH_DATA_ROOT=/srv/dfoh`. RRC00, IPv4, 2024-04-15 00:00 <= t < 00:30 UTC;
six update files at 0000, 0005, 0010, 0015, 0020, 0025. History=0.
CAIDA serial-1 snapshot: 2024-04-01; RIB: bview.20240415.0000.gz.
This is new-link candidate research, not a hijack classifier; no labels produced.

Python 3.12.16; pybgpkit-parser 0.26.0; PyArrow 27.0.0; DuckDB 2.0.1;
Pydantic 2.14.4; NetworkX 3.7; ijson 3.6.0; psutil 7.2.2.
Dependencies are not locked. Feature contract is `dfoh-delta18-v2`, before-minus-after.

## Publication verification

Read-only revalidation checked all six raw manifests/compression/SHA-256 identities,
six COMPLETE source checkpoints, normalized-output checkpoint hashes and schemas,
candidate/export COMPLETE manifests and hashes, topology publication, feature CSV
publication and compact-RIB COMPLETE publication. No regeneration was performed.

| Metric | Verified count |
|---|---:|
| CAIDA baseline edges | 495,601 |
| RIB elements (reused) | 54,991,005 |
| Compact RIB edges / paths | 214,061 / 5,392,244 |
| Update elements | 2,329,052 |
| Normalized routes | 956,882 |
| Edge occurrences | 2,936,881 |
| Unique update edges | 10,356 |
| Topology union edges | 499,443 |
| Candidates | 187 |
| Evidence rows | 6,730 |
| Feature rows / features per row | 187 / 18 |

Five feature rows use the documented missing-endpoint all-zero BEFORE fallback;
no preexisting candidate edges were reported. Standard CLI export does not enable
optional 30-minute recurrence enrichment.

SHA-256 identities:
- CAIDA raw: `090d56b56d16cd82cf76976503b627a8fa7024bcbc0b57fecfc8bd9e04679c2d`
- RIB raw: `722e56db9ef37f690f25ae4d97702eb92978f6b4da973a04a850418e68745be0`
- Normalized routes: `22c4550a75293e42d0fd3db567307f27c7b6ebf3545b0434cdc372b025934648`
- Edge occurrences: `b27ca21007a3c4216bd54fdfb36114c8821cc3c3e976e0e2c035741547ea55d5`
- Topology: `0b92a9960c5b5f5edf1aaab0f7a60d08edcec59336528703492e0f2ed2a97b8d`
- Feature CSV: `cc1f8d755d931762cb630ad3a79ca8d1b8baf6406b31d95557d062ce9314c71d`

Data remains external: `/srv/dfoh/interim/2024-04-15/{routes_clean,observed_edges}`;
run outputs under `/srv/dfoh/processed/2024-04-15/rrc00-2024-04-15-server-30m-v1/`
(`rib_compact`, `candidates-two-pass`, `dfoh-export`, topology and `features`).
Standalone CAIDA uses checksum-backed stage state, not a separate COMPLETE manifest.
No raw/generated data is included in this report or Git baseline.

## Record accounting

The categories partition the input exactly:

`2,329,052 = 1,365,747 IPv6 filtered + 6,423 rejected IPv4 announcements
+ 820,559 accepted IPv4 announcements + 136,323 retained IPv4 withdrawals`.

`956,882 normalized routes = 820,559 announcements + 136,323 withdrawals`.
All-family messages: 2,098,674 announcements + 230,378 withdrawals = 2,329,052.
Thus IPv6 includes 1,271,692 announcements and 94,055 withdrawals.
Rejected reasons: private ASN 5,245; AS loop 1,162; AS set 16 (sum 6,423).
Other-filtered residual is zero; no invalid-prefix/out-of-interval counters recorded.
Withdrawals are retained routes, not accepted AS paths; IPv6 filtering precedes
path validation. Six source checkpoints contain 237 committed batches total.

## Measured performance

Resumed workflow elapsed 778.856 seconds (12m58.9s); earlier RIB preparation excluded.
All stage exit codes were zero.

| Stage | Seconds | Sampled CPU average / interval peak (100%=one core) |
|---|---:|---|
| Download updates | 3.956 | unavailable |
| Parse updates | 196.417 | 99.9% / 100.5% |
| Build edges | 46.644 | 97.6% / 97.6% |
| Candidate plan | 1.055 | unavailable |
| Two-pass candidates | 157.295 | 131.8% / 133.2% |
| Export | 171.890 | 101.7% / 107.1% |
| Topology | 26.400 | insufficient samples |
| Features | 170.830 | 100.0% / 100.0% |

Parsing: ~11,858 elements/s; edges: ~62,964 occurrences/s; features: ~1.09 rows/s.
CPU observations indicate ~1 core for most stages, ~1.32 for candidates, not 24-core use.
Highest recorded stage peak RSS: 953,120 KiB (~931 MiB), export.
Highest sampled RSS: 969,895,936 bytes. Minimum available RAM: 61,637,738,496 bytes.
Minimum sampled free disk: 312,056,922,112 bytes (~290.63 GiB).
Peak sampled logical data tree: 1,030,654,297 bytes including existing CAIDA/RIB.
Final logical sizes: raw 449,183,835; interim 234,896,058; processed 346,608,318 bytes.
Sampled free-disk reduction: 230,449,152 bytes; includes shared-filesystem activity.
RIB preparation separately took 6,872.883 seconds; reported staging 736,545,031 bytes,
final Parquet total 313,578,316 bytes, merge spill 0. Its RSS report is not guaranteed
an OS lifetime peak. Verified publication allows owned compact-part cleanup.

## Limitations and next optimization gate

Existing telemetry has 25 samples ~30 seconds apart, storage inventories ~60 seconds;
not 10-second profiling. Per-core CPU, child-process accounting, instantaneous peaks,
exact temporary/spill high-water marks and checkpoint-write latency were not captured.
Physical reads were zero in sampled intervals (page cache); logical I/O was nonzero.
Export/features do not refresh the shared stage heartbeat; queue/process samples
provided liveness. Startup logged one stale old-RIB-PID monitor warning, not a worker
failure. No RAM/disk alert threshold was crossed; no unfinished publication remained.

The initial queue failed because `queue.py` shadowed stdlib queue during PyArrow import.
An operator-local renamed, guarded queue was repaired/tested before this resumed run;
that helper, its live viewer and logs are outside this Git checkout and are not
versioned by this baseline. Processing source/config stayed unchanged. Earlier
validation: 434 tests passed, 6 real-MRT tests deselected; Ruff/mypy/pip check passed.

Optimization hypotheses, not fixes: profile repeated Python conversions/scans in
parsing/export; optimize exact feature BFS/cache reuse; then benchmark bounded
per-file parallelism. Preserve all schemas, multiplicity, provenance and recovery
invariants. Use a new run/config for altered checkpoint/batch policies.

## Git publication gate

Live remote freshness could not be established: SSH strict host-key verification
failed; noninteractive HTTPS requested unavailable credentials. Do not equate the
cached origin/main with live GitHub main. Resolve host trust/authentication using
approved procedures, fetch, and require HEAD == origin/main before committing.
If upstream advanced, stop and review integration separately; do not force-push.
Recommended tag: `server-baseline-v1`; verify it does not already exist. Commit only
this document, then push main and the annotated tag atomically after review.
