# MarketLake · Portfolio and interview brief

## Project summary

A researcher needs to recover yesterday's data even after an exchange
corrects a trade. MarketLake preserves the original observations, resolves
the latest valid revisions and publishes complete, verifiable snapshots.
It provides both a corrected view and the evidence needed to revisit a
previous calculation. The primary engineering challenge is keeping those
two views consistent across retries, late records and partial writes.

**Repository description.** Revision-aware market data lakehouse with
PySpark, Delta Lake, verified Parquet snapshots, research SQL and bounded
Databricks and Snowflake adapters.

**Demonstrated skills.** Python, typed interfaces, PySpark windows and joins,
Delta history and merge, DuckDB SQL, PyArrow, fixed-point arithmetic, file
integrity, point-in-time analysis, recovery testing, experiment design,
GitHub Actions and technical documentation. The Databricks job and Snowflake
client are implemented. Live deployment and provider costs remain unverified.

## CV bullets

Select two or three based on the role. The first and third emphasize
research correctness. The second and fourth emphasize data engineering.

- Built a local PySpark and Delta Lake pipeline for 100,000 synthetic trade and quote events, verifying 57,620 minute, daily and spread rows against an independent Python calculation.
- Implemented revision-aware ingestion, immutable Parquet publications and failure recovery, preserving historical results across duplicate deliveries, corrections and trade withdrawals.
- Reconstructed 2,851 active ETH/BTC one-minute bars from 64,062 Binance spot trades across two UTC days, matching official OHLCV and trade counts exactly and accounting for 29 inactive minutes.
- Benchmarked full and incremental publication on identical final histories across two three-pair experiments. Incremental median elapsed time was 20–34% lower on the tested local workload.

Sources are the [two Phase 4 experiments](../performance.md),
[public comparison](../results/phase-4-public.json) and [recovery trace](../results/phase-5-recovery.json).
The timing bullet concerns the Phase 4 implementation before the Phase 5
identity pass. Name that version if you quote it. For the current code,
prefer the first three bullets. Avoid claims about profitability, real-time
latency, production deployment or live Snowflake reconciliation.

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

Finish with scope. The local engine, public data comparison and failure
tests have run. The bounded Databricks job body has run under local Spark.
I would require actual job IDs, warehouse query IDs, measured usage and
cleanup receipts before describing a deployed cloud platform.

## Five-minute technical walkthrough

| Time | What to show | What to explain |
|---|---|---|
| 0–1 min | [Input](../../fixtures/events.jsonl) and [expected prices](../../fixtures/expected.json) | File identity, revision identity, event time and first receipt |
| 1–2 min | [Ingestion](../../src/marketlake/lake.py) | Why two conflicting payloads for the same revision must block approval |
| 2–3 min | [Gold](../../src/marketlake/gold.py) and [identity](../../src/marketlake/identity.py) | Stable open and close, decimal sums, winner selection and reproducible IDs |
| 3–4 min | [Failure trace](../results/phase-5-recovery.json) | Old price during the interrupted export, new price after retry, pinned historical query |
| 4–5 min | [Query plans](../results/phase-4-layout.json) and [gate ledger](../acceptance.md) | Explain why one file remained competitive and which cloud claims are pending |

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
publication. The cloud design has a second independent approval boundary.
Snowflake stages only curated Parquet, checks typed rows, and conditionally
moves its own pointer. SQL readers pin one version across statements.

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

## Future extensions

| Idea | Difficulty and effort estimate | Prerequisites | What it teaches and where it helps |
|---|---|---|---|
| Multi-day partition study | Intermediate, 2–4 days | Larger catalog and verified sample | File sizing and scan planning for long lookbacks |
| V2 point-in-time features and API | Intermediate, 2–3 weeks | Stable daily panel and explicit feature availability | Window leakage, schema versioning and research reuse |
| V3 Kafka replay | Advanced, 3–5 weeks | Proven batch parity and replayable sources | Checkpoints, delayed corrections and stream recovery |
| Concurrent writers | Advanced, several weeks | Explicit ownership, coordination and race tests | Serialization of approval and conflict resolution |

These are planning estimates. For more questions use the [interview bank](README.md).
For a live presentation follow the [ten-minute demo](../recovery-demo.md).
