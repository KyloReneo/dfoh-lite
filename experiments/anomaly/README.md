# Five novelty detectors and a supervised reference

**All five missed KLAYswap.** This held for the four published paths and
the 118 distinct RRC00 paths, for both possible direction flags and both
feature sets. The 27-feature Random Forest (RF) still led on the controlled
test. These comparisons use the [same test rows](../main27/README.md) and
[archived case inputs](../link_votes/README.md) as the prior run.

## Common calibration

All models use a threshold set to flag at most 150 of 7,500 presumed
normal calibration links (2%). Results below use this rule. Rates shown
are measured on the test set. K and C refer to KLAYswap and Celer.
Votes are counts out of 118 and 79 RRC00 paths respectively. The last
column is the number of alerts among 622 usable unlabeled links.

| Features | Model | TPR | FPR | F1 | ROC AUC | K votes (bidi 0 / 1) | C votes | Alerts |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 27 | Random Forest | 96.73% | 1.91% | .9739 | .9965 | 2 / 1 | 79 | 49 |
| 27 | Isolation Forest | 46.54% | 2.02% | .6266 | .9232 | 0 / 0 | 79 | 1 |
| 27 | LOF | 42.31% | 1.91% | .5867 | .9450 | 0 / 0 | 0 | 4 |
| 27 | One-Class SVM | 51.00% | 2.18% | .6659 | .9223 | 0 / 0 | 78 | 2 |
| 27 | Autoencoder | 9.39% | 2.18% | .1683 | .7360 | 0 / 0 | 0 | 6 |
| 27 | Graph autoencoder | 6.76% | 1.98% | .1243 | .6971 | 0 / 0 | 50 | 3 |
| 24 | Random Forest | 77.02% | 1.90% | .8610 | .9744 | 0 / 0 | 79 | 9 |
| 24 | Isolation Forest | 22.36% | 1.83% | .3600 | .7619 | 0 / 0 | 0 | 1 |
| 24 | LOF | 4.87% | 1.90% | .0912 | .7629 | 0 / 0 | 0 | 3 |
| 24 | One-Class SVM | 21.16% | 2.16% | .3431 | .7608 | 0 / 0 | 0 | 2 |
| 24 | Autoencoder | 10.90% | 1.74% | .1935 | .7019 | 0 / 0 | 79 | 3 |
| 24 | Graph autoencoder | 11.19% | 1.80% | .1981 | .6419 | 0 / 0 | 79 | 4 |

The five new detectors learn from presumed normal data only. This is
one-class novelty detection. The 24-feature input excludes the three
supervised scores `degree`, `cone` and `cone_degree`. The 27-feature
input includes these auxiliary forests, making those pipelines hybrid.
Comparing the two settings shows how strongly some detectors rely on
the supervised features. With 24 inputs Isolation Forest had the highest
test TPR among the five, with 27 it was One-Class SVM. LOF had the highest
ROC AUC of the five in both settings. AUC integrates across thresholds.

The original 27-feature RF at its fixed threshold of 0.5 reproduces 96.76%
TPR, 1.93% FPR, 51 checked alerts and a missed KLAYswap. The 24-feature
supervised refit at 0.5 flagged KLAYswap only under the unverified
`bidi=0` scenario. Its test FPR was 7.47%. This is inconclusive and
outside the common operating point. Both RF settings are in the CSVs.

## Protocol and limitations

- We reproduced the original stratified split with seed 20240416. Of the
  45,000 fitting rows, the five models use only the 22,500 presumed
  legitimate links. The 7,500 normal calibration rows come from the
  original 15,000 tuning split. The original RF used that split in its
  earlier model selection. RF24 uses the same hyperparameters and all
  45,000 fitting labels. RF27 is the frozen portable forest.
- The held-out 18,000 links include 9,000 simulated forgeries and 9,000
  presumed legitimate links. All thresholds come from calibration scores
  before test or incident scoring. Sort descending and place the cut one
  floating-point step above the 151st score to keep boundary ties together.
  Read exact cuts from run.json or use float_precision="round_trip" in pandas.
  Larger scores are more anomalous. Only RF outputs class probabilities.
- Novelty inputs use empirical quantiles fitted on reference links only,
  transformed to normal scores clipped to +/-3. We retain the original
  missing-value conventions. Isolation Forest uses 300 trees and samples
  of 512, novelty LOF uses 35 neighbors and the RBF one-class SVM uses
  nu=0.02 and gamma=scale. Both neural models reconstruct normalized
  features with a 32–8–32 ReLU network and score mean squared error.
  Training stops on internal reference validation. The hidden sizes,
  clipping and 2% calibration budget are experimental choices.
- GraphAE is an inductive **attribute-reconstruction** graph autoencoder.
  Each AS link is a node of a line graph. A mean aggregation layer joins
  each feature vector to the mean of training links sharing an endpoint.
  The first learned layer transforms self and neighbor channels jointly.
  The decoder reconstructs the node features. Each training node excludes
  itself. Scoring never connects two query rows. Absent neighbors give
  a zero vector (2,251 test rows and all Celer rows). The reference graph
  stays fixed in April 2024, including for retrospective scoring.
- Each distinct path gets one vote. Half or more positive votes raise an
  alarm. We preserve separate published and archived votes. The missing
  February RADb input required both binary scenarios for KLAYswap. Never
  add the two scenarios together. GraphAE27 flagged 50 of 79 Celer archive
  paths and missed its one published path. With 24 features, paths for the
  same link here have identical feature values for a given direction flag.
- Two 2022 positive cases rescored with 2024 models cannot establish live
  detection accuracy. The 647 observed candidates are unlabeled. Fewer
  alerts can reflect missed events. All 647 have raw votes, 25 lack checked
  paths and receive a separate abstention.

## Reproduce from a checkout

Use Python 3.11 and the dependencies below. Numerical training can vary
across platforms. The first verification recomputes all tables from the
saved scores. The last two commands refit and export new tables.

```sh
python -m pip install -e ".[features]" numpy==1.26.4 scipy==1.14.1 pandas==2.3.3
python -m scripts.anomaly.report --check
python -m scripts.anomaly.run --out data/processed/novelty
python -m scripts.anomaly.report --folder data/processed/novelty
```

[metrics.csv](metrics.csv) contains confusion counts, evaluation metrics and
alert totals. [incidents.csv](incidents.csv) contains path votes by case,
source and direction. [links.csv](links.csv) uses the same row identifiers
as [the original votes](../link_votes/link_votes.csv).
[run.json](run.json) records input hashes, thresholds, training epochs
and graph coverage. The numeric arrays in `scores.npz` use keys such as
`OCSVM27_test` and suffixes calibration, test, cases and observed, in
the row orders defined in [data.py](../../scripts/anomaly/data.py).
`endpoints.npz` contains recoded endpoint pairs. Zero denotes any unseen
endpoint. Shared structure is preserved. Raw AS paths and AS numbers are
omitted. To recreate it locally use the original main split keys and
detailed 27-feature observed CSV in a fresh directory.

```sh
python -m scripts.anomaly.data --keys "$DATASET" --observed "$OBS" --out "$OUT"
```
