# DFOH-Lite main classifier

This experiment trains a Random Forest on one AS path per candidate link.
It follows [Holterbach et al., NSDI 2024, sections 6.2–6.3 and 7.1](https://www.usenix.org/system/files/nsdi24-holterbach.pdf#page=9)
using a local April 2024 snapshot. An observed terminal link is presumed
legitimate (0). A simulated terminal link receives label 1. No BGP messages
were sent. These labels support a controlled experiment. Predictions on live
traffic require independent validation.

## Try it from a checkout

Run from the repository root in an isolated Python 3.11 or 3.12 environment.
The first command installs the scoring and training dependencies. The second
scores the held-out sample. The third rebuilds the model from the packaged
data. Choose fresh output paths.

```sh
python -m pip install -e ".[features]"
python -m scripts.main27.score --model experiments/main27/main_rf.npz --input experiments/main27/test_27.csv.gz --output predictions.csv
python -m scripts.main27.train --data experiments/main27 --out experiments/results/refit --jobs 4
```

For observed rows, use the [27-feature export](../../docs/FULL_FEATURES.md)
as input to the score command. The score is a per-path estimate under equal
class sampling. The CLI preserves candidate identifiers when supplied. It
does not aggregate paths or confirm an incident.

| File | Contents |
| --- | --- |
| [train_27.csv.gz](train_27.csv.gz) | 60,000 links including the tuning subset, 30,000 per class |
| [test_27.csv.gz](test_27.csv.gz) | 18,000 held-out links, 9,000 per class |
| [main_rf.npz](main_rf.npz) | Trained tree splits and leaf probabilities, read with NumPy and pickle disabled |
| [metrics.json](metrics.json), [cv.csv](cv.csv) | Decision threshold, metrics, selected settings and grid results |
| [test_predictions.csv](test_predictions.csv) | Label, score and prediction in test-file order |
| [dataset.json](dataset.json), [clusters.csv](clusters.csv) | Input digests, class counts, missingness and achieved sampling counts |
| [audit.json](audit.json), [importance.csv](importance.csv) | Isolation checks, sensitivity checks and impurity-based feature importance |

Both CSVs contain the same 27 numeric features as `X_27.csv`, followed by
`label`. The classifier selects exactly those 27 columns by name. Pandas can
read the compressed files directly. The hashes in `dataset.json` cover the
uncompressed CSV bytes. Audit keys and the native joblib copy stay local.
Only load trusted joblib files.

## Results at a threshold of 0.5

| Test population | Rows | Detection rate | False positive rate | F1 | ROC AUC |
| --- | ---: | ---: | ---: | ---: | ---: |
| Entire held-out sample | 18,000 | 96.76% | 1.93% | 0.9739 | 0.9965 |
| Complete cone and peering data | 14,140 | 96.40% | 1.90% | 0.9711 | 0.9964 |
| Equal class counts within each path length | 10,626 | 95.50% | 2.58% | 0.9643 | 0.9940 |

The full test produced 8,708 true positives, 292 missed simulations,
8,826 true negatives and 174 false positives. The two subsets reuse the
same fitted model and threshold. The length check takes equal numbers
from each class at each path length in shuffled test order. Precision
and F1 depend on the class ratio, which differs from real BGP traffic.

## Experimental design

1. The input graph has 76,842 ASes and 499,443 undirected edges. It combines
   [RIPE RIS RRC00](https://data.ris.ripe.net/rrc00/2024.04/) IPv4 paths at
   2024-04-15 00:00 UTC with [CAIDA serial-1](https://publicdata.caida.org/datasets/as-relationships/serial-1/)
   dated April 1. The previous graph uses the April 14 16:00 UTC RIB.
   The auxiliary scores come from three separate forests. The sampler
   excludes all 24,000 auxiliary target links and the 647 observed candidates.
   The audit verifies the 78,000 distinct base paths against the opening RIB.
2. Sample existing terminal edges without replacement, excluding bridges.
   Use a real path with at least four ASes. For simulations, sample cluster
   pairs proportional to the historical link count raised to 3/4. Use K-means
   on degree and [ASRank](https://asrank.caida.org/) cone size with a separate
   Tier 1 group, following the [reference sampling code](https://github.com/bgproutes-io/forged_origin_hijacks_detection/tree/main/core/sampling/main).
   Only feasible pairs absent from both graphs and the RADb exclusion set
   are eligible. Use a unique real base path with at least three ASes.
   Finite path pools and exclusions change the achieved cluster frequencies.
3. Hide the target edge if present when computing degrees and neighbor
   histograms. Compute exact before-minus-after topology deltas. Compare
   12 examples against the original Python feature implementation. Use
   April 1 AS Organizations, April 13 PeeringDB and April 14 RADb. Direction
   evidence combines path order, RIB directions and RADb policy declarations.
   Retain the existing −1 peering sentinel and default cone size of 1.
   3,857 test rows lack some peering information and 7 have a cone fallback.
4. Reserve a stratified 25% of the 60,000 development links for four-fold
   grid search by ROC AUC. Train 100 trees on the other 45,000 examples.
   The selected depth is 12, minimum leaf size is 3 and feature sampling
   is `sqrt`. The test set plays no role in model selection. All test
   scores from the portable forest matched the fitted scikit-learn model.
5. The split holds out target links and full path witnesses. ASes, path
   segments, graph and dates can still be shared. This is a single-collector,
   same-snapshot experiment using simulated positives. The history, dates,
   bidirectionality window and parameter grid differ from the paper. The
   647 observed candidates have no verified labels and are excluded from
   these metrics.

## Rebuild from historical inputs

Install `python -m pip install -e ".[features,main27]"` for the accelerated
topology calculation. The scripts use local archived inputs. File names
and expected hashes are in `dataset.json`. Set `RAW` to the input directory,
`AUX` to the directory holding the previous auxiliary splits, `PDB` to the
PeeringDB and AS Organizations directory and `OBS` to the detailed observed
CSV. The graph and IRR files contain two tab-separated ASNs per line without
a header. The RIB TSV contains distinct normalized space-separated AS paths,
a tab and an example prefix per line. Use the auxiliary training recipe in
[the feature guide](../../docs/FULL_FEATURES.md) to create the trusted models.
Use a fresh work directory on each run.

```sh
WORK=data/processed/main27
python -m scripts.main27.sample --graph "$RAW/midnight_graph.tsv" --previous "$RAW/graph.tsv" --irr "$RAW/irr.tsv" --cones "$RAW/asrank-20240401.csv" --rib "$RAW/paths_midnight.tsv" --aux-train "$AUX/train.csv" --aux-test "$AUX/test.csv" --candidates "$OBS" --out "$WORK"
python -m scripts.main27.topology --graph "$RAW/midnight_graph.tsv" --work "$WORK"
python -m scripts.main27.build --graph "$RAW/midnight_graph.tsv" --cones "$RAW/asrank-20240401.csv" --peeringdb "$PDB/peeringdb_2_dump_2024_04_13.json" --as-org "$PDB/20240401.as-org2info.jsonl.gz" --radb "$RAW/radb.db.20240414.gz" --trusted-models data/processed/path-models --cutoff-utc 2024-04-15T00:00:00Z --work "$WORK" --out "$WORK/dataset"
python -m scripts.main27.train --data "$WORK/dataset" --out "$WORK/model"
python -m scripts.main27.audit --work "$WORK" --graph "$RAW/midnight_graph.tsv" --previous "$RAW/graph.tsv" --irr "$RAW/irr.tsv" --rib "$RAW/paths_midnight.tsv" --aux-train "$AUX/train.csv" --aux-test "$AUX/test.csv" --candidates "$OBS"
python -m scripts.main27.package --work "$WORK" --out "$WORK/derived"
```

The packaged experiment only contains derived numeric features, labels,
aggregate diagnostics and model parameters. Keep source snapshots, AS paths,
row keys and local environments out of Git.
