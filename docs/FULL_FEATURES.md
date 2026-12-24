# Exporting the 27 features

Run from the repository root with Python 3.11 or 3.12. The optional exporter
uses local files and keeps the original `export-ml-topological` output intact.
The 18 existing features alone cannot recover the paths or peer attributes.
Keep the data, trained models and generated output outside Git.

## Inputs for the April 15 two-hour example

| CLI option | File and contract |
| --- | --- |
| `--ml-csv` | `ml_topological_candidates.csv` from `export-ml-topological`, with 11 metadata columns and 18 original measurements. Keep its manifest when available. |
| `--evidence` | The same `candidate_paths.parquet` file or partitioned dataset used for the handoff. |
| `--topology` | The same published `topology_edges.parquet` and adjacent manifest, taken at the start of the window. |
| `--peeringdb` | PeeringDB v2 JSON dump dated April 13, with org, net, netixlan and netfac endpoints. Each endpoint needs a Unix generation timestamp before the cutoff. |
| `--as-org` | CAIDA AS Organizations JSON Lines, gzip, April 1. |
| `--radb` | RADb RPSL dump, gzip, April 14. |
| `--cones` | April 1 ASRank CSV with `asn,cone`, or the project's customer-cone Parquet. Match the definition used for training. |
| `--trusted-models` | A trusted local directory with `info.json`, `rf_degree.joblib`, `rf_cone.joblib` and `rf_cone_degree.joblib`. Loading joblib can execute arbitrary code. Use only models you trust. |

Use snapshots from before the observation window. The exporter checks embedded
PeeringDB and Parquet cone dates, model cutoff, native graph publication and
the input hashes in the ML manifest when present. It checks dates in standard
AS organization, cone and RADb filenames when recognized. Verify the actual
vintage of external files independently. A filename alone cannot establish it.

For an existing standalone handoff without the native manifest, the historical
replay also accepts a headerless two-column baseline edge TSV and an aggregate
evidence CSV with these columns (additional columns are ignored).

```text
candidate_id,asn_low,asn_high,as_path,hop_index,first_seen_utc,last_seen_utc,path_observation_count,origin_adjacent,in_last_six
```

Use one row per candidate and distinct normalized space-separated path, a
zero-based hop, UTC ISO timestamps and True/False flags. Counts and first/last
times must match the candidate. Verify that the TSV is the graph used to compute
the 18 values. A standalone CSV lacks the native provenance checks.

## Run

```sh
python -m pip install -e ".[features]"
```

If you already have trusted models from the project, skip training. To rebuild
them from the existing auxiliary training split, use the following command.
The cutoff describes the data used to create the training split. Verify this
before training and keep the held-out split separate.

```sh
python scripts/train_aspath_models.py --train data/raw/train.csv --cutoff-utc 2024-04-15T00:00:00Z --output-directory data/processed/path-models
```

The training CSV requires `degree_1` through `degree_6`, `cone_1` through
`cone_6` and `label`. The two classes in our auxiliary experiment are
observed paths (0, presumed legitimate) and simulated forged origins (1).
The script fits 100 trees per model using the previously selected parameters.
The example uses 20,000 training rows. No candidate labels are derived here.

Adapt the local paths to the files listed above. Use the same config as the
original run, including any data-root override. Choose a fresh output directory.

```sh
dfoh export-ml-full \
  --config configs/server-2h.yaml \
  --ml-csv data/processed/ml/ml_topological_candidates.csv \
  --evidence data/processed/candidate_paths.parquet \
  --topology data/processed/topology_edges.parquet \
  --peeringdb data/raw/peeringdb_2_dump_2024_04_13.json \
  --as-org data/raw/20240401.as-org2info.jsonl.gz \
  --radb data/raw/radb.db.20240414.gz \
  --cones data/raw/asrank-20240401.csv \
  --trusted-models data/processed/path-models \
  --output-directory data/processed/full-27
```

## Reading the result

- `X_27.csv` contains exactly 27 unscaled numeric features, including rows
  with missing-value flags in the companion table. It has no target column.
- `ml_features_27.csv` has the same row order, plus identifiers, path support,
  direction evidence and quality flags. Repeated announcements contribute to
  `path_observation_count`. Each distinct (candidate, path) gets one row.
- `checked_paths_27.csv` keeps four identifiers and the 27 features for rows
  passing all checks. Select the feature names in `manifest.json` for ML.
- `manifest.json` records the column order, configuration, file hashes and counts.

The first 18 features are copied unchanged, including the legacy spelling
`preferential_attachement`. The remaining columns are computed as follows.

| Features | Calculation |
| --- | --- |
| `degree`, `cone`, `cone_degree` | Class-1 scores from three random forests. Subtract the next AS value from the current value along the directed path. Keep the final six differences per metric, padding short paths on the left with zeros. The combined model alternates cone and degree. Missing lookups use 1 and increment a missing count. |
| `country_dist`, `ixp_dist`, `facility_fac_dist`, `facility_cities_dist`, `facility_country_dist` | For each endpoint, count attributes across one-hop neighbors, once per neighbor and attribute. Use PeeringDB with CAIDA country fallback. Compare endpoint histograms by cosine distance. Empty input yields −1. |
| `bidi` | Set to 1 if both directions have evidence from the configured BGP window or RADb. Path order gives BGP direction. A policy owner naming a peer contributes owner → peer, expanding explicit AS-set members. |

The quality filter requires both graph endpoints, a nonnegative shortest-path
delta, no defaulted path values, a candidate hop among the final six and all
five distances available. This is a screening rule. It does not recompute the
18 measurements or certify a link as legitimate. For model evaluation, group
paths from the same link together when splitting data.

The RRC00 replay from 00:00 to 02:00 UTC on 2024-04-15 yielded 647 candidates
and 4,593 link/path rows, of which 4,102 rows from 622 links passed the checks.
The export uses the whole window and is suitable for retrospective analysis.
The auxiliary scores are uncalibrated. A final hijack decision would require a
separate labelled dataset and classifier.
