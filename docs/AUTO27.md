# Historical RRC00 to 27 features

Run from the root of `feature/complete-27-features` with Python 3.11 or 3.12
including `venv` and pip. On Linux use `python3.12` if needed.

```bash
python run27.py 2024-04-15T00:00:00Z 2024-04-15T02:00:00Z
```

Only the two timestamps are required. The launcher installs dependencies
in `.venv-27` on first use. A provisioned environment with
`pip install -e ".[features,window]"` can run
`python -m dfoh.auto27 START END` directly.

- Use a completed historical interval with both endpoints on five-minute
  boundaries. ISO dates mean midnight, missing offsets mean UTC and explicit
  offsets are converted to UTC. The interval includes the start and excludes
  the end. For all of April 15, use `2024-04-15 2024-04-16`.
- Longer runs split at midnight UTC. Each day has its own opening graph,
  new-link decisions and models. Daily rows are concatenated under one header.
  A link and path can appear on multiple days.
- Enable outbound HTTPS for PyPI, RIPE RIS and CAIDA, plus anonymous passive FTP
  to ftp.radb.net for the historical RADb archive. Consider at least 8 GB RAM
  and several GB of free disk for a short run. The two-hour example used
  about 1.15 GB of raw inputs. RIB processing can take several minutes.
  Archive coverage and server availability limit the usable dates.
- The optional `--root /path/to/storage` changes the cache and results root
  from `data/auto27`. Use a directory controlled by the local user.
  Rerunning reuses validated downloads and extracted RIB paths. Partial
  downloads can resume where the server supports ranges. A completed result
  is reused after checking its CSV hashes. Use a new root for a fresh run.
  A missing required archive stops publication. Failed downloads do not
  produce a partial final CSV.

## Read the results

For the command above, open `data/auto27/20240415T0000Z_20240415T0200Z/`.

| File | Content |
| --- | --- |
| `X_27.csv` | Exactly 27 numeric columns, one row per distinct candidate link and normalized directed path per daily window |
| `ml_features_27.csv` | Same order, with link IDs, AS paths, counts, direction evidence, missing-data indicators and `passes_checks` |
| `checked_paths_27.csv` | Rows passing quality checks with four identifying columns followed by the 27 features |
| `manifest.json` | Time bounds, source names, URLs, hashes, sample counts, model settings and output hashes |

The reference interval yielded 647 candidate links, 4,593 link/path rows
and 4,102 checked rows covering 622 links. An interval without new links
produces headers only. A complete numeric schema does not guarantee complete
evidence. The full file preserves the project's fallback values, including
`-1` for unavailable peering distances. Checked rows require supported topology,
a candidate among the last six hops, complete path degree and cone lookups
and all five peering distances. No hijack ground truth or final classification
is added.

## How inputs are selected

1. Download the [RIPE RIS RRC00 archive](https://data.ris.ripe.net/rrc00/)
   for the opening 00, 08 or 16 UTC RIB at or before the start, the RIB eight
   hours earlier, and all five-minute updates from the opening RIB to the end.
   Build the baseline from normalized IPv4 paths, preceding announcements
   since the opening RIB and [CAIDA relationships](https://publicdata.caida.org/datasets/as-relationships/serial-1/).
   New links are absent from this baseline. Withdrawals do not erase history.
2. Compute the existing 18 topology differences per link. Use monthly
   [ASRank](https://api.asrank.caida.org/v2/graphql) cone sizes and graph
   degrees for the last six path differences. Monthly relationships and
   cone snapshots and quarterly [AS Organizations](https://publicdata.caida.org/datasets/as-organizations/)
   must have dates before the window's UTC day. Up to six release periods
   are searched. A snapshot date does not establish its publication time.
3. For each nonempty daily window, train three temporary random forests
   from 10,000 observed examples and 10,000 simulated examples. Observed
   paths come from the earlier RIB and must be supported by the baseline.
   Simulations append an origin to an observed base path. Sample endpoint
   groups by degree and cone size, excluding loops, previously seen links,
   current candidate links and matched RADb policies. The window's candidate
   set is used for exclusion, so this is an offline experiment. The three
   scores can differ from a previous run with other training data.
4. Calculate five neighbor-distribution distances from
   [PeeringDB snapshots](https://publicdata.caida.org/datasets/peeringdb-v2/)
   and AS Organizations. Check PeeringDB generation times against the
   actual cutoff. The April 15 midnight example uses the April 13 dump
   because the April 14 dump was generated after midnight. Use direction
   evidence in observed paths and [RADb](ftp://ftp.radb.net/radb/dbase/archive/)
   to compute `bidi`. The search for each daily archive goes back up to
   31 days. RADb is distributed over plain FTP. Local SHA-256 digests
   detect later changes but do not authenticate the publisher.

For full column definitions and previously saved handoffs, see
[the offline exporter](FULL_FEATURES.md).
