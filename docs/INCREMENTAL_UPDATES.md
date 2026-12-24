# Immutable incremental update publication (Linux)

`dfoh expand-updates --config configs/server-2h.yaml --parent-config configs/server.yaml`
consumes verified cached raw updates only. It never downloads sources, rebuilds the
RIB, detects candidates, or computes features. Run as the storage owner, with the
existing venv. Loading a config does not start processing.

## Layout and compatibility

With `DFOH_DATA_ROOT=/srv/dfoh`, raw remains shared under
`/srv/dfoh/raw/ripe-ris/<collector>/<date>/`. Only this new command uses isolated
`interim/<date>/<child-run-id>/expanded_updates/` checkpoints and
`processed/<date>/<child-run-id>/expanded_updates/` publications. Legacy config
resolution, output paths and fingerprints are unchanged. Only the run ID and
update-window end may differ from the parent. Use a distinct run ID per extension.
The parent must be an exact prefix, with identical parser/filter/storage settings
and `persist_mrt_records=false`. New parser/config/code identities require review,
not rewriting legacy fingerprints.

Parent inputs may be legacy parse/edges checkpoint-backed datasets or a previous
COMPLETE expanded publication. The parent schemas, source cache, signatures,
checkpoints, part hashes, normalized IDs, timestamps and exact route/edge multiset
are checked. All requested raw files must already exist and match their manifest.
Missing sources fail before processing; download provisioning is a separate task.

Only new sources are decoded, each with existing SourceBatches checkpoints.
Routes, rejections and edges are published per new source. Already completed child
sources are validated and reused on retry. Original observation IDs and repeated
identical observations remain intact; ID validation is not deduplication.

Combined datasets hard-link validated parent/new parts into local manifest-listed
paths without copying bytes. Same-filesystem hard-link support is required; failure
is explicit, never a copy/symlink fallback. Treat both parent and child Parquet as
immutable: an in-place write through either hard link changes the shared inode.
Move or delete canonical data only under a separately reviewed retention policy.

## Publication and recovery

The child lock excludes simultaneous attempts for that child; the deployment
wrapper can additionally enforce one worker per data root. A request binds complete
configuration, parent publication/checkpoint identity and chronological sources.
The publisher stages closed Parquet links and partition manifests, validates exact
multiplicity with DuckDB EXCEPT ALL, and rechecks parent identity before publication.
It saves a pending publication descriptor, renames the staging directory, then writes
`manifest.json` with `status=COMPLETE` last. Consumers MUST require this final marker,
not just `_dataset.json` or directory existence. Failed attempts retain owned work;
rerun the same command/config. Rename-before-marker recovery revalidates pending
outputs before completing the marker. Completed retries validate/reuse, not overwrite.

Validation uses 512MB/one-thread DuckDB without disk spill and fails closed on OOM;
large-window scalability is not certified by synthetic tests. The 8GiB free-space
reserve is checked before work and each new source, not a full capacity estimate.

## Safe first commands (no data processing)

```bash
cd /opt/dfoh-lite
DFOH_DATA_ROOT=/srv/dfoh .venv/bin/dfoh --root /opt/dfoh-lite \
  config validate --config configs/server-2h.yaml
.venv/bin/dfoh expand-updates --help
```

Only after missing raw files are separately approved/provisioned:

```bash
DFOH_DATA_ROOT=/srv/dfoh .venv/bin/python -m dfoh.deployment \
  --root /opt/dfoh-lite --data-root /srv/dfoh -- expand-updates \
  --config configs/server-2h.yaml --parent-config configs/server.yaml
```

Do NOT run legacy `parse updates` with this config to obtain incremental behavior;
legacy date-scoped outputs are intentionally unchanged. This publication contains
only updates, not a new baseline/topology/candidate/ML publication.
