# Phase 4 runbook · Pinned research queries and independent checks

## Use the local SQL suite

Follow [engine setup](testing.md). Run from the repository root in the activated
environment. `make generate publish` prepares the default seeded publication
in a new checkout. If the default research root already contains your research,
use an isolated checkout or specify `--lake` for each query. Keep the original
root and archives together. The example dates refer to synthetic UTC days
2025-01-01 and 2025-01-02.

```sh
make research-test
make generate publish
export PYTHONPATH=src
PID=$(python3 -c 'from marketlake.snapshots import read_snapshot; from pathlib import Path; print(read_snapshot(Path("work/research"), "current")["publication_id"])')
python3 -m marketlake.research minutes --publication "$PID" --venue SIM --instrument I1 --start-minute 28928160 --end-minute 28928163
python3 -m marketlake.research ranking --publication "$PID" --venue SIM --day 20089
python3 -m marketlake.research coverage --publication "$PID" --venue SIM --day 20089
CUTOFF=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["available_at_ns"])' "work/research/publications/$PID/manifest.json")
python3 -m marketlake.research panel --publication "$PID" --cutoff "$CUTOFF" --output "work/panel-$PID.parquet"
```

Every query requires an approved ID or the explicit word `current`. The runner
resolves it once per call and checks the manifest and file digests. Pin one
ID for multi-query work. Paths in `--output` must be new. Without that option,
the CLI prints one JSON object per row, with decimals encoded as strings.

| Query | Unit and intended use |
|---|---|
| [minutes](../sql/research/minutes.sql) | Whole UTC minutes since epoch, inclusive start and exclusive end. No fabricated empty bars. |
| [ranking](../sql/research/ranking.sql) | Dense rank by unrounded USD notional within one venue and UTC day. Ties share a rank. |
| [coverage](../sql/research/coverage.sql) | Day-level counts of traded, quoted, overlapping, unquoted and silent minutes, plus extreme spreads. Instruments absent from both feeds have no row. |
| [changes](../sql/research/changes.sql) | Compare every minute value by stable key. Includes additions and removals. A changed high alone also triggers a row. |
| [panel](../sql/research/panel.sql) | One unadjusted USD row per closed trading day, instrument and venue, with source ID, availability and requested cutoff in nanoseconds. |

The panel filters a **specified** publication. It returns no rows before that
version's recorded availability. It never silently falls back to an older version.
The timestamp is written during local publication, before the final pointer
change. It represents simulated availability. A remote warehouse would need
its own observed commit time. This 24/7 example assumes whole lots and no corporate actions.
The SQL uses DuckDB parameters and reads the local synthetic exports only.

## Reproduce from a fresh namespace

Install the pinned Python dependencies and Java 17 first. Cache the two
JVM jars once with `bash scripts/delta_jars.sh`. The full command below
reuses cached dependencies. It creates an isolated run and refuses to reuse
an existing output directory. Choose a new name to repeat it.

```sh
export MARKETLAKE_DELTA_JARS="$PWD/work/delta-jars/delta-spark_2.12-3.3.1.jar,$PWD/work/delta-jars/delta-storage-3.3.1.jar"
make reproduce RUN_DIR=work/reproduction-01
```

The [runner](../scripts/reproduce.py) checks Python, the runtime probe, Delta
ingestion, recovery, bridge and research tests. It then runs the
[measurement script](../scripts/measure.py), [layout comparison](../scripts/layout.py)
and compares logical hashes with the [recorded baseline](results/phase-4-benchmark.json).
Read `verification.json` first. A missing receipt, false verification flag or
nonzero exit is a failed run. The experiment folder retains `report.json`,
`panel.parquet`, sample roots, log files and `layout/layout.json`. Spark event
logs can include machine-specific environment details. Keep those logs local.
For a practical correction comparison after this run, try

```sh
ROOT=work/reproduction-01/experiment/incremental-0
OLD=$(python3 -c 'from marketlake.snapshots import read_snapshot; from pathlib import Path; import sys; print(read_snapshot(Path(sys.argv[1]),"current")["parent_id"])' "$ROOT")
python3 -m marketlake.research changes --lake "$ROOT" --before "$OLD" --publication current
```

Expect one changed minute for I1. Keep original input archives, approved
manifests, exports and reports for research you need to reproduce. Review the
complete named run before retiring disposable benchmark copies. Do not delete
individual Delta files, shared source archives or part of a publication.

## Reconcile public spot history

The [pinned inventory](../configs/binance.json) covers ETHBTC on January 1 in
2024 and 2025. The [publisher's documentation](https://github.com/binance/binance-public-data)
describes the unit change, raw columns and accompanying SHA-256 files.
Use a local cache with `curl` and sufficient disk for the temporary lake.

```sh
make public-fetch
make public-check
```

The first invocation downloads missing ZIP and CHECKSUM pairs from
[Binance public data](https://data.binance.vision/) and runs the check.
The second reads only cached files. Neither needs an exchange login. CI
exercises miniature archives offline. No raw archive belongs in Git.

The [adapter](../src/marketlake/binance.py) verifies the published hash
against both the pinned digest and the local bytes, then streams one
named CSV member. A changed archive requires investigation before repinning.
The [verification job](../scripts/public_check.py) creates isolated temporary
Delta tables for each day, aggregates the resolved trades in Spark, and
writes `work/public-check.json`. Missing required candles, missing active
bars or differing OHLCV or trade count cause a failing exit after the report.
Inspect the minute keys and both rows in `issues` before changing any rule.

Prices are BTC per ETH. Quantities use integer units of 0.00000001 ETH,
a lossless storage scale for these archives. Convert lots back to ETH for
volume comparison. The replay uses exchange time as a placeholder receipt
because there is no observed collector clock. It bypasses the synthetic USD
instrument dimension and never enters the research publication namespace.
No public-feed latency, quote asset turnover, execution quality or strategy
performance is inferred.
