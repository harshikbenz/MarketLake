# MarketLake · Portfolio and interview brief

## Project summary

A researcher needs to recover yesterday's data even after an exchange
corrects a trade. MarketLake preserves the original observations, resolves
the latest valid revisions and publishes complete, verifiable snapshots.
It provides both a corrected view and the evidence needed to revisit a
previous calculation. The primary engineering challenge is keeping those
two views consistent across retries, late records and partial writes.

**GitHub description**

Revision-aware financial data lakehouse with PySpark, Delta Lake, Airflow
and PostgreSQL. Reproducible research snapshots, worker recovery and SQL benchmarks.

**Demonstrated skills**

Python, PySpark windows and joins, Delta merges, versioned Parquet,
DuckDB, PostgreSQL transactions and query plans, Airflow backfills, Docker
Compose, GitHub Actions, time-aware research, numerical testing and
performance measurement.

## CV bullets

Choose two or three that you can reproduce and explain. Describe this as a
project. The worker processes shared one machine in each run.

- Processed 7.55 million Binance spot trades with PySpark and Delta Lake on two local workers, matched 7,200 one-minute bars against exchange OHLCV and trade counts, and verified idempotent PostgreSQL loads.
- Built a PySpark and Delta Lake pipeline for one million synthetic trade and quote events across ten daily snapshots, reproducing all ten publication IDs on macOS and Linux.
- Published 57,620 curated rows from a 100,000-event fixture to PostgreSQL and verified reader consistency through transaction rollback and lost commit acknowledgements.
- Orchestrated daily batches with Airflow and Docker Compose, rejecting stale quotes and restoring the failed interval through backfill. Separately verified Spark task recovery after worker loss.
- Reconstructed 2,851 active one-minute ETH/BTC bars from 64,062 public Binance trades across two UTC days, matching official OHLCV and trade counts and accounting for 29 inactive minutes.

| Claim | Evidence to open | Boundary to explain |
|---|---|---|
| Real spot trades | [Archive study](../phase-11.md) | Five symbol-days, one host, historical archives. Reruns add no new executions. |
| Million events | [Two-host comparison](../../tests/test_scale.py), [daily runs](../phase-9.md) | Ten independent daily approvals. A combined query checks 43,200 grouped results. |
| Serving | [Transaction tests](../../tests/postgres_engine.py), [SQL plan](../results/phase-9-index.json) | Different fixture from the scale study. The warm ten-row lookup is a server measurement. |
| Scheduling and recovery | [Airflow run](../phase-8.md), [worker drill](../../scripts/worker_loss.py) | Separate exercises. No claim about a host outage or arbitrary side effects. |
| Public data | [Comparison](../results/phase-4-public.json) | Historical trade and candle equality. Collector arrival times are unknown. |

For a performance follow-up, show [the six correction trials](../results/phase-10-measurements.json).
Median elapsed time fell from 14.78 s for a two-day rebuild to 11.45 s
for a one-day repair on that Mac. Setup of the prior snapshot is outside
the timer. Do not apply this result to the million-event study.

## 30 seconds

MarketLake solves a problem that can break reproducibility in quantitative
research. Yesterday's trades can be corrected after a result is published.
I kept each revision, generated exact financial bars with Spark, and made
researchers select an approved snapshot. I then interrupted a withdrawal
during export and showed that the previous price stayed visible until
recovery. I also checked the bar calculations against two days of public
Binance trades.

## Two minutes

Start with the corrected-trade example. Two trades at 100 and 101 produce
a volume-weighted price of 100.66666667. Correcting the first price to 102
changes it to 101.33333333. Withdrawing the second trade leaves 102. All
three are valid answers at different points in the history.

Explain the storage choices. Bronze preserves each physical line. Silver
holds identified revisions so a duplicate cannot double the lots. Gold
resolves the winners and builds minute and daily bars, plus separate
quote statistics. Every publication binds those outputs to source history
and file digests. The researcher can pin an earlier ID across queries.

Describe a test. During the withdrawal I injected a failure after one file
was written. The active snapshot stayed on the corrected price. Retrying
completed all tables and moved the pointer. Querying the original ID still
returned the first price. A separate check compared all three logical
outputs from full rebuild and incremental repair.

Finish with operation and scale. PostgreSQL stages a new version under
a transaction and checks the values before moving its reader pointer.
Airflow passes IDs between tasks. I tested a lost commit response and
a stale delivery, then verified the backfill. I also processed a million
synthetic events in ten daily runs and compared one and two Spark workers
on one host. The more balanced layout did not reduce median latency.
A separate two-day Binance comparison checked the arithmetic against
published candles. Hosted Databricks and Snowflake remain unverified.

## Five-minute technical walkthrough

| Time | What to show | What to explain |
|---|---|---|
| 0–1 min | [Input](../../fixtures/events.jsonl) and [expected prices](../../fixtures/expected.json) | File identity, revision identity, event time and first receipt |
| 1–2 min | [Ingestion](../../src/marketlake/lake.py) | Why two conflicting payloads for the same revision must block approval |
| 2–3 min | [Gold](../../src/marketlake/gold.py) and [identity](../../src/marketlake/identity.py) | Stable open and close, decimal sums, winner selection and reproducible IDs |
| 3–4 min | [Failure trace](../results/phase-5-recovery.json) | Old price during the interrupted export, new price after retry, pinned historical query |
| 4–5 min | [SQL plans](../results/phase-9-index.json), [timings](../phase-9.md) | Explain a ten-row index scan, the one-host limit and a more even partition split that failed to improve latency |

## Architecture discussion

A producer writes immutable JSONL batches. Validation checks the manifest,
size, row totals and bytes first. The physical ledger records each file
digest and line number. Quarantine gives operators the raw line and typed
reason. The history table stores logical revisions keyed by source, venue,
event ID and revision. An instrument or time correction can move a row
between groups without changing its identity.

To query a collector cutoff, filter observed deliveries before ranking
revisions. For current results, take the highest resolved revision and
apply its operation. A withdrawal removes a contribution. If a correction
moves a trade from minute 600 to 601, rebuilding only 601 leaves a stale
row in 600. The local pipeline identifies affected days from both sides
and rebuilds those days in full. Unaffected rows are carried into a
standalone export. Conflicts and old corrections can delay publication.

The writer computes a stable ID from typed revision history and versioned
transform definitions. Attempt IDs describe individual executions. A
verified manifest, approval map and one local reader pointer prevent access
to half an export. An audited switch can temporarily select an older
publication. The database has an independent approval boundary. PostgreSQL locks
one pointer, bulk loads the new version and verifies all typed rows before
commit. SQL readers pin one version across statements. Airflow checks that
the reader sees the same ID and row counts as the lake. Lag can exist
between the two approvals.

## Code reading order

Read from top to bottom. Each step prepares the concepts needed for the next.

| Files | Prerequisite | Responsibility and what to inspect |
|---|---|---|
| [Fixture](../../fixtures/events.jsonl), [reference](../../src/marketlake/reference.py) | Dictionaries and fractions | Hand-check VWAP, rank revisions and remove winning tombstones. |
| [Contracts](../../src/marketlake/contracts.py), [manifest](../../src/marketlake/manifests.py) | Python types and bytes | Understand where invalid rows and whole-file failures diverge. |
| [Intake](../../src/marketlake/intake.py), [lake](../../src/marketlake/lake.py) | Sets, group-by, join keys | Follow canonical equality, quarantine and first-observation fields into Delta. |
| [Dimensions](../../src/marketlake/dimensions.py), [Gold](../../src/marketlake/gold.py) | Windows and timestamps | Test effective intervals, receipt eligibility, deterministic tie-breaking and rounding. |
| [Identity](../../src/marketlake/identity.py), [publisher](../../src/marketlake/pipeline.py) | Hashes and state transitions | Distinguish the operation, attempt, content and manifest. Find the no-change branch. |
| [Snapshots](../../src/marketlake/snapshots.py), [research](../../src/marketlake/research.py) | Files, SQL and joins | Identify the only way a candidate becomes readable and where to pin an ID. |
| [Demo](../../scripts/recovery_demo.py), [publication tests](../../tests/publications.py) | Exceptions and assertions | Predict the visible rows after each failure. Find the stale rollback test. |
| [Adapter](../../src/marketlake/binance.py), [public check](../../scripts/public_check.py) | Units and time buckets | Account for every market minute without inventing receipts. |
| [Measurement](../../scripts/measure.py), [layout](../../scripts/layout.py) | Statistics and execution plans | Separate data equality from a benchmark and compare raw samples. |
| [Standalone](../../src/marketlake/standalone.py), [engine](../../src/marketlake/engine.py) | Processes and Spark tasks | Locate the master, one-core executors and the worker-loss evidence. |
| [PostgreSQL](../../src/marketlake/postgres.py), [schema](../../sql/postgres/schema.sql) | ACID, primary keys and analytical windows | Trace the pointer lock, COPY, exact read-back and the gap rule for returns. |
| [DAG](../../jobs/airflow/marketlake_daily.py), [daily command](../../scripts/daily_task.py) | UTC intervals and retries | Find the immutable token and the rejection before a stale day reaches SQL. |
| [Scale](../../scripts/scale_query.py), [report](../../scripts/scale_report.py) | Hash partitions and medians | Locate the action timer and compare all grouped values before interpreting speedup. |
| [Release checks](../../scripts/verify_v1.py) | Reading JSON evidence | Check what is fixed across runs and which timestamps may change. |
| [Databricks job](../../jobs/databricks/smoke.py), [bridge](../../src/marketlake/bridge.py), [warehouse](../../src/marketlake/warehouse.py) | SQL transactions and retries | Trace the receipt, exact comparison, conditional update and lost acknowledgement. |
| [Audit](../../scripts/audit_release.py) and [CI](../../.github/workflows/ci.yml) | Test evidence | Decide which conclusions can be drawn from local and hosted runs. |

## Decisions and real debugging stories

| Issue | Investigation and decision | Cost or lesson |
|---|---|---|
| Tiny files | A day predicate pruned a file, yet the first warm median rose from 1.476 to 1.671 ms. Kept one file per small table. | Re-measure at the target scale. Fewer scanned files alone cannot predict latency. |
| Conflicting revisions | Arrival order can change. Compare canonical economics and hold a disputed winner until an explicit higher revision resolves it. | A single disputed trade can delay fresh results. |
| Stable retries | A random run ID identified attempts but differed across equivalent rebuilds. Hash the typed Silver history, sort tokens and keep a separate attempt ID. | One more history scan and sort. Keep the approval manifest for exact provenance. |
| Failed setup on Linux | One new CI step skipped Make's source-path setup. Reproducing with the environment variables unset exposed the import error. Use the same Make target on both hosts. | Test the command from a clean shell. See the [successful rerun](https://github.com/harshikbenz/MarketLake/actions/runs/49217618939). |
| Driver-side boundaries | Bounded source validation and local comparisons simplify a readable oracle. Large feeds would overwhelm those paths. | Scale tests should measure memory and exact parity before replacing the oracle. |
| Uneven load | Grouping by label put 800,000 rows in one partition. Adding the minute cut the maximum to 126,994. Median latency still increased at fixed worker count. | A smaller maximum can cost more shuffle bytes. Keep the workload and timing boundary fixed. |
| Airflow startup | The first Compose run stopped during metadata setup. Inspecting the logs identified a missing asynchronous database driver. The image now checks both driver imports. | Run the full scheduler and database together. Importing the DAG alone misses integration errors. |

## Future extensions

| Idea | Difficulty and effort estimate | Prerequisites | What it teaches and where it helps |
|---|---|---|---|
| Multi-day partition study | Intermediate, 2–4 days | Larger catalog and verified sample | File sizing and scan planning for long lookbacks |
| V2 point-in-time features and API | Intermediate, 2–3 weeks | Stable daily panel and explicit feature availability | Window leakage, schema versioning and research reuse |
| V3 Kafka replay | Advanced, 3–5 weeks | Proven batch parity and replayable sources | Checkpoints, delayed corrections and stream recovery |
| Concurrent writers | Advanced, several weeks | Explicit ownership, coordination and race tests | Serialization of approval and conflict resolution |

These are planning estimates. For more questions use the [interview bank](README.md).
For a live presentation follow the [ten-minute demo](../recovery-demo.md).
