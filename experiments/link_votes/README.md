# Link votes and historical checks

## Observed candidates

The [frozen main classifier](../main27/README.md) scored 4,593 distinct
link/path rows from RIPE RIS RRC00 on April 15, 2024, 00:00–02:00 UTC.
Each path votes once. A score of at least 0.5 is a positive vote.
A link alerts if at least half the votes are positive, including ties,
following [DFOH section 6.3.1](https://publis.icube.unistra.fr/docs/18016/DFOH_nsdi24.pdf#page=8).
Message multiplicity is retained as support. Neither support nor the average
path score determines the vote.

| Input | Paths | Covered links | Alerts | No alert | No usable path |
| --- | ---: | ---: | ---: | ---: | ---: |
| All observations | 4,593 | 647 | 54 | 593 | 0 |
| Passing the existing quality checks | 4,102 | 622 | 51 | 571 | 25 |

The [quality filter](../../docs/FULL_FEATURES.md) checks graph coverage,
last-six-hop placement, defaulted path values and missing peer attributes.
Three of the original 54 alerts lose all support after filtering. All
622 covered links keep their original decision. Nine alerts in each run
are exact ties. Nineteen of the original alerts have just one distinct path.

Among the 51 checked alerts, 25 have a strict majority across multiple
paths, 17 depend on a single path and 9 are ties. The local file
`multi_path_majority.csv` lists the first group for manual review.
This grouping leaves the decision rule unchanged. Several paths may
share the same upstream networks.

A flagged link is a review candidate. A link without an alert still has
unknown ground truth. The local snapshot of [Li Chen's incident index](https://github.com/li-ch/bgp-incidents)
contains 42 records and none in April 2024. The index is incomplete by
design. It cannot establish an error rate for these 647 links. See
[summary.json](summary.json) for the input hashes and counts.

## Reproduce the scores

From the repository root, use Python 3.11 or 3.12. All model inputs for
offline verification are included. No raw archives or joblib files are needed.

```sh
python -m pip install -e ".[features]"
python -m scripts.main27.verify_votes
```

[observed.csv.gz](observed.csv.gz) contains the 27 features, row identifiers,
support count and quality flag. [path_scores.csv](path_scores.csv) contains
scores and [link_votes.csv](link_votes.csv) contains both decisions. Row
numbers are zero-based in the reserved export, with links numbered by first
appearance. The release omits the AS identifiers and full paths of unverified
alerts. To produce identified results locally, supply the original
[feature export](../../docs/FULL_FEATURES.md) and incident index.

```sh
python -m scripts.main27.vote --input data/processed/full-27/ml_features_27.csv --index data/raw/bgp-incidents/index.csv --out data/processed/votes
```

The output includes all paths and links, two alert lists, and a separate
`needs_data.csv` for links with no checked path.

## Historical validation

Use the reported cases from [DFOH section 7.1](https://publis.icube.unistra.fr/docs/18016/DFOH_nsdi24.pdf#page=10).
[MANRS](https://manrs.org/2022/02/klayswap-another-bgp-hijack-targeting-crypto-wallets/)
and [Coinbase](https://www.coinbase.com/blog/celer-bridge-incident-analysis)
provide the incident context. [cases.json](../../scripts/main27/cases.json)
records the selected prefix, start, reported AS paths and ordered terminal
pair. The two targets were checked against both auxiliary splits, both main
splits and the 647 reserved links. Neither target appeared in any of them.

For each event, build a topology from the midnight RRC00 IPv4 RIB and the
corresponding CAIDA monthly relationships. Both links are absent at midnight.
Use dated ASRank, AS Organizations and PeeringDB inputs. Match exact-prefix
announcements with the reported ordered final hop in the two consecutive
five-minute RRC00 files beginning with the file containing the reported start.
Normalize prepends, reject invalid paths and deduplicate. Score the published
paths and the archived paths separately. The same link may appear at different
vantage points. Do not pool the two sets of votes.

| Event | RRC00 window (UTC) | Matched announcements | RRC00 positive votes | Reported positive votes | Decision |
| --- | --- | ---: | ---: | ---: | --- |
| KLAYswap | 2022-02-03 01:00–01:10 | 184 | 1 or 2 of 118 | 0 of 4 | Missed |
| Celer cBridge | 2022-08-17 19:35–19:45 | 93 | 79 of 79 | 1 of 1 | Detected |

The authors detected both incidents using the reported paths. Our frozen
model missed KLAYswap on both sets of paths. The February 2 RADb download
did not complete. Its only effect on the input vector is the binary
`bidi` feature. We held the other 26 features fixed and evaluated every
path twice. With `bidi=0`, two archived paths voted positive. With
`bidi=1`, one did. Neither setting reaches the 59 votes required. The
two rows per path are alternative scenarios and the measured flag is
null in the metadata. The `complete` field checks the other features
within each scenario. Celer uses the August 16 RADb archive.

The model and auxiliary forests are from April 2024. Applying them to earlier
data is a retrospective case study. The inputs are anchored to known
incidents, so this tests classification given the target link. It cannot
establish prospective detection, end-to-end discovery or false positive rates.
The path sets are multiple observations of two positive cases.

See [case votes](case_votes.csv), [path features](case_features.csv) and
[provenance](historical.json). The direction sensitivity check repeats
the vote with the other 26 features fixed and each possible binary value.

## Rebuild the historical features

This optional procedure requires the original training and candidate files
for overlap checks, the trusted auxiliary models used by the main experiment,
and access to [RIPE RIS](https://data.ris.ripe.net/rrc00/),
[CAIDA](https://publicdata.caida.org/datasets/), [ASRank](https://asrank.caida.org/)
and the RADb 2022 archive. The fetch command downloads roughly 1 GB.
Use the same files recorded in the main experiment's dataset manifest.
Set RAW, GRAPHS, AUX, DATASET, MODELS and OBS to local paths. AUX contains
the auxiliary splits, DATASET contains the main split keys, and OBS points
to the held-out detailed candidate CSV. Select fresh result directories.
Only load trusted joblib files.

The replay defaults to requiring both RADb files. To reproduce the two
KLAYswap scenarios, use a raw directory with the February RADb file absent
and add `--bound-missing-radb` to the replay command. Other inputs remain
mandatory. The offline verification above always uses the published rows.

```sh
python -m pip install -e ".[features,main27,bgpkit]"
python -m scripts.main27.fetch_replay --out "$RAW"
python -m scripts.main27.replay_graph --raw "$RAW" --graphs "$GRAPHS" --day 20220203
python -m scripts.main27.replay_graph --raw "$RAW" --graphs "$GRAPHS" --day 20220817
python -m scripts.main27.replay --raw "$RAW" --graphs "$GRAPHS" --trusted-models "$MODELS" --dataset "$DATASET" --aux-train "$AUX/train.csv" --aux-test "$AUX/test.csv" --observed "$OBS" --out data/processed/replay
```
