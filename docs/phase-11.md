# Phase 11 · MarketLake V1.1.0 and real Binance spot trades

## 1. Objective

Build a persistent historical dataset using public market files and local compute.
Target 5–10 million unique executions, verify the financial values, and prove
that restarting a job leaves one copy of each minute in PostgreSQL.

## 2. Functionality implemented

A pinned study, arbitrary inclusive date ranges and daily catch-up share one
publisher. No exchange credentials are required. The optional SQL mirror
serves active minutes and daily summaries. The scheduler runs only while
its foreground process is running.

## 3. Files created or modified

| Area | Read in order |
|---|---|
| Inputs | [Pins](../configs/spot.json), [archive checks and cursor](../src/marketlake/spot.py) |
| Processing | [Controller](../scripts/spot.py), [Spark transformation](../scripts/spot_pipeline.py), [scheduler](../scripts/spot_daily.py) |
| Serving | [DDL and daily view](../sql/postgres/spot.sql), [transaction](../scripts/spot_store.py) |
| Tests | [Offline](../tests/test_spot.py), [engine](../tests/spot_engine.py), [increment](../tests/spot_increment.py), [disposable database](../scripts/spot_check.sh) |
| Integration | [Make](../Makefile), [Actions](../.github/workflows/ci.yml), [documentation checks](../scripts/check_docs.py), [version](../pyproject.toml) |
| Handoff | [Specification](specification.md), [roadmap](../ROADMAP.md), [status](../STATUS.md), [portfolio](interview/portfolio.md) |

## 4. Important concepts

An execution ID identifies a trade within a symbol. Two symbols may share an
ID. Spark counts distinct IDs within a day and checks for intersecting or
reversed ID ranges across published days of each symbol. The second check
assumes monotonically advancing Binance IDs across dates. Both tested adjacent
pairs had contiguous ranges. IDs break ties between identical event timestamps.

## 5. Design decisions

The [public source](https://github.com/binance/binance-public-data) supplies
historical executions and exchange-computed candles. Each day is immutable
and lacks collector receipt timestamps. The V1.0 JSONL revision pipeline
retains its own 100,000-row limit and separate evidence. Historical archive
ingestion reuses the Spark bar logic and the exchange comparison. One day
at a time bounds staging size and allows granular recovery.

The local writer uses a nonblocking file lock. A same-filesystem rename
publishes a complete day. PostgreSQL commits separately. When SQL fails,
the next run can use the validated files and retry the transaction.
The cursor advances only after all requested checks succeed for that symbol-day.

## 6. Implementation walkthrough

1. Verify each ZIP against its named SHA-256 sidecar. The study also checks
   ten repository pins. Other files use the first accepted sidecar in the cache.
2. Expand a single bounded CSV in staging. Enforce field count, numeric precision,
   flags and date boundaries. Convert milliseconds through 2024 and microseconds
   from 2025 into nanoseconds. Materialize the typed Delta data at version zero.
3. Recompute minute open, high, low, close, volume, execution count, notional
   and VWAP. Match the first six metrics to Binance. Pay special attention to
   zero-trade candles, where no synthetic trade should appear.
4. Read back the exact Parquet values with DuckDB, hash the ordered logical
   rows, record file checksums and rename the directory. Replay verifies
   the manifest and file inventory before reusing it.
5. With `--postgres`, copy at most 1,440 active minutes into the database.
   Compare all columns in order before committing. On replay, compare the
   existing rows to the source and reject discrepancies.

## 7. Execution instructions

Complete [setup](testing.md#integration-environment) on Linux or macOS with
curl available. Start at the repository root with the virtual environment
active and the pinned Delta jars exported.

```sh
export PYTHONPATH=src
make spot-study
python scripts/spot.py --study
python scripts/spot.py --fetch --symbols ETHUSDT SOLUSDT --start 2025-01-01 --end 2025-01-02
```

The Make target downloads missing study archives. The second
runs offline. The last selects a subset. To add another supported spot symbol,
use the range command with its uppercase Binance identifier. Missing files
fail the run. Use `--root work/another-study` for a separate history.

### Query the data locally

```sh
python - <<'PY'
import duckdb
print(duckdb.sql("""
    SELECT symbol, day, count(*) AS minutes, sum(trade_count) AS trades,
           first(open ORDER BY minute_bucket) AS first_price,
           last(close ORDER BY minute_bucket) AS last_price
    FROM read_parquet('work/spot/published/*/????-??-??/minutes.parquet')
    GROUP BY symbol, day ORDER BY day, symbol
""").fetchall())
PY
```

### Serve verified minutes

For an existing private local PostgreSQL database, set `PGHOST`, `PGUSER`
and `PGDATABASE` to the intended connection. The role must be able to
create the dedicated `marketlake_spot` schema. Use standard libpq authentication.
Run `python scripts/spot.py --study --postgres` after the study. Then query
the same database with `psql`.

```sql
SELECT day, symbol, trades, active_minutes, close, round(vwap, 8) AS vwap,
       round(100 * daily_return, 4) AS return_pct
FROM marketlake_spot.daily
ORDER BY day, symbol;
```

The January 2 ETHUSDT close is 3,455.67. Dividing by the prior close of
3,360.38 and subtracting one gives 2.8357% after conversion to percent.
A missing previous calendar day gives a null return. VWAP uses total
notional divided by total volume. Filter by symbol and day when comparing specific runs.

### Daily operation

Run `make spot-daily` for BTCUSDT, ETHUSDT and SOLUSDT or select other pairs
with `python scripts/spot_daily.py --symbols ETHUSDT SOLUSDT --postgres`.
This starts a foreground process immediately, then runs at 02:00 UTC
(07:30 India time). Stop it with Ctrl-C. No daemon is installed.
The first run starts two UTC days behind today to allow for publication delay.
The next run resumes at each symbol's saved date. A historical range is a
separate request and leaves daily cursors alone. Use the same serving options
across scheduled runs. If adding PostgreSQL later, explicitly replay older
dates with `--postgres` to fill that database.

For a single catch-up use `python scripts/spot.py --daily --symbols ETHUSDT`.
Inspect `work/spot/next-ETHUSDT.json` and per-run `verified.json` or
`failed.json` under `work/spot/runs`. The latest successful receipt can
be older than a failed attempt. A blocked date stops the run. Repair the
underlying problem and retry without manually advancing the cursor.

## 8. Example execution

| UTC day | Symbol | Unique trades | Matched minutes | Closing price in USDT |
|---|---|---:|---:|---:|
| 2025-01-01 | BTCUSDT | 1,516,556 | 1,440 | 94,591.79 |
| 2025-01-01 | ETHUSDT | 1,182,219 | 1,440 | 3,360.38 |
| 2025-01-01 | SOLUSDT | 865,024 | 1,440 | 194.28 |
| 2025-01-02 | ETHUSDT | 2,373,075 | 1,440 | 3,455.67 |
| 2025-01-02 | SOLUSDT | 1,615,355 | 1,440 | 208.31 |
| **Total** | **5 symbol-days** | **7,552,229** | **7,200** | |

The ten ZIP files total 70,182,563 bytes. The same inputs on a second
machine yielded the same publication IDs and logical minute hashes.

| Experiment | Build | Unchanged replay | Scope |
|---|---:|---:|---|
| [macOS ARM64](results/phase-11-real.json) | 45.13090 s | 0.10538 s | ZIPs already cached, no database. The build used 147 Spark tasks. |
| [Linux x86-64](results/phase-11-linux.json) | 72.55404 s | 0.36769 s | Build includes download and SQL load. Replay verifies all stored rows. |

These are single observations. The controller times source checks, Spark
startup when needed, processing, shutdown and event-log analysis. Interpreter
startup is excluded. Python peak memory excludes the JVMs. Unchanged replay
does no Spark work. It measures validation cost. The hosts and timed work differ.

### Cached full build and daily update on one Linux runner

[Raw timings](results/phase-11-increment.json) · [Execution log](https://github.com/harshikbenz/MarketLake/actions/runs/50785836052/job/156723593972)

| Run | New trades | New partitions | Seconds |
|---|---:|---:|---:|
| Full study in a fresh root | 7,552,229 | 5 | 85.01309 |
| Seed January 1 in another fresh root | 3,563,799 | 3 | 50.54771 |
| Add January 2 for ETH and SOL | 3,988,430 | 2 | 50.45371 |
| Repeat the same daily request | 0 | 0 | 0.00026 |
| Verify all five existing partitions | 0 | 0 | 0.10910 |

The experiment copied identical archives before timing and excluded SQL and
network transfer. The test clock supplies January 3 and 4 for the two-day
publication lag. The runner measured actual processing time. The full build
ran first. The two branches used matching publication and row hashes.
With January 1 already available the update took 50.45 s. Starting from
empty, both daily jobs together took 101.00 s, longer than one full build.
Each separate processing run pays Spark startup and shutdown costs. One
trial per path cannot establish typical speedup. The empty daily request
only checked cursors. The final verification also hashed the five datasets.

## 9. Testing performed

Run `make check research-test spot-test` for the core suite and a generated
archive fixture. An intentionally rejected timestamp prints a Spark error.
The test verifies the cause and the command should exit successfully.
For the network-enabled checks, use an unprivileged Linux account with
PostgreSQL server binaries and `pg_config` available or set `PG_BINDIR`.

```sh
bash scripts/spot_check.sh work/spot-check-01
```

Use a new path. The script creates its own socket-only database, verifies all
7,200 rows on initial load and retry, deliberately changes a count to test
drift detection, and removes its temporary server. It keeps the local lake
and timing files. The public job runs on manual workflow dispatch or a
push with `[spot]` in the message. Routine tests use an offline fixture.

## 10. Acceptance gates and final audit

[Acceptance P11](acceptance.md) requires matching economic data and a
repeatable load. The five partitions contain no missing bars, missing
candles, differing candles or duplicate trade IDs. Every active minute
survived the independent SQL read-back. No replay contributes to the
unique execution total.

## 11. Bugs and fixes

The first real run failed during Spark plan analysis because the shared
aggregate also constructs a quotes plan. The spot adapter now supplies
typed null bid and ask fields. The archive fixture exercises that path,
out-of-order numeric IDs, empty minutes, duplicate rejection, a changed
high, and incorrect timestamp units. Bad candidates leave no published day.

## 12. Learning documentation

Trace the [first BTC minute](learning/phase_11.md), then attempt the exercises
before reading the [answers](learning/solutions.md#phase-11).
The [learning index](learning/README.md) places this after the V1.0 audit.

## 13. Remaining limitations

Workers share one machine. Archive hashes verify bytes against publisher
checksums. An upstream revision requires review and a fresh namespace.
Cached downloads are reused without polling the server for changes.
Trade ZIPs are limited to 256 MB and the single extracted CSV to 2 GB.
This study measures historical event time. Collector availability, live
streaming, hosted Databricks and Snowflake execution remain outside its evidence.
The existing Airflow exercise is separate from the opt-in spot scheduler.

## 14. GitHub status

The [initial implementation](https://github.com/harshikbenz/MarketLake/commit/cd9f1ab7b7de8c18fa466bdc3ae736de320f4bac)
passed the [Linux checks](https://github.com/harshikbenz/MarketLake/actions/runs/50742355949),
including [PostgreSQL results](https://github.com/harshikbenz/MarketLake/actions/runs/50742355949/job/156580284921).
The [benchmark commit](https://github.com/harshikbenz/MarketLake/commit/9cc9139ab2f654f80627f52d52a4c92189bb17d0)
passed the [incremental comparison](https://github.com/harshikbenz/MarketLake/actions/runs/50785836052/job/156723593972).
The [branch history](https://github.com/harshikbenz/MarketLake/actions) identifies
the checks for later documentation changes.

## 15. Next phase

Keep V2 research interfaces and V3 streaming deferred. The next learning
checkpoint is explaining an interrupted SQL load and reproducing one day
from its source hashes.
