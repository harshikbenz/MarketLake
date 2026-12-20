# Phase 8 · A scheduled market day

## 1. Objective

Schedule UTC batches, reject stale inputs before publication, recover a
lost database acknowledgement and backfill a failed day with no cloud account.

## 2. Functionality

A two-day isolated exercise runs an Airflow scheduler, DAG processor and
execution API, PySpark standalone, Delta Lake and PostgreSQL. It deliberately
introduces two failures and verifies the committed state afterward.

## 3. Files and responsibilities

| Files | Change |
|---|---|
| [DAG](../jobs/airflow/marketlake_daily.py), [task command](../scripts/daily_task.py) | Define stage order, pinned inputs, retries and verification |
| [Freshness](../src/marketlake/scheduling.py), [tests](../tests/test_scheduling.py) | Check UTC boundaries, separate feed lags and input identity |
| [Fixture](../scripts/airflow_fixture.py), [observer](../scripts/airflow_drill.py) | Deliver synthetic inputs and check real task states and SQL results |
| [Dockerfile](../Dockerfile), [Compose](../compose.yaml), [database bootstrap](../jobs/airflow/init-db.sh) | Provide an isolated local environment and separate database roles |
| [Host runner](../scripts/compose_check.py), [Make](../Makefile), [CI](../.github/workflows/ci.yml) | Reproduce the experiment and check cleanup |

## 4. Concepts

Scheduled data intervals, DAG dependencies, immutable inputs, task retries,
transaction visibility, event-time lag, historical backfills and scoped cleanup.

## 5. Decisions

Run one DAG at a time. Keep the application and Airflow dependencies in
separate Python environments. Use a five-minute demonstration threshold
for each synthetic feed. Record machine-readable alerts locally. Do not
contact external services or require a hosted account.

## 6. Walkthrough

The scheduler catches up 1 and 2 January 2025. On the first day the
warehouse commits and then loses its acknowledgement. On the second
day ten final quotes are absent. After checking the rejection the
observer supplies a new immutable delivery and requests a failed-only
Airflow backfill. The resulting SQL history must have exactly two versions.

## 7. Run

From the repository root use Python 3.11 or 3.12, Make, a local Linux
container engine with Docker Compose v2 and a Unix socket. Allow several
GiB of available memory and disk for Airflow, the JVMs and image build.
The initial build downloads public dependencies. Use a new output path.

```sh
make test
make airflow-check RUN_DIR=work/airflow-01
cat work/airflow-01/verified.json
```

Use the wrapper for the disposable demonstration. It generates per-run
credentials, starts a new Compose project and removes its own volumes.
The successful output survives in the specified directory. Do not use
a remote Docker context. No user database is needed. An existing
container installation on this Mac was unavailable, so full verification
runs in the Linux orchestration job.

## 8. Example

| Delivery | Trade lag | Quote lag | Expected outcome |
|---|---:|---:|---|
| First day | 59 s | 29 s | Publish once and recover the lost reply |
| Short second day | 59 s | 629 s | Fail validation with a visible STALE event |
| Repaired second day | 59 s | 29 s | Backfill, verify two total versions |

## 9. Tests

Five unit tests cover the inclusive threshold, next-day boundary,
invalid and retracted data, absent feeds, changed bytes, input pinning
and malformed paths. A local two-worker run produced 1,440 bars, rejected
the stale batch without changing approval, then produced 2,880 bars,
two daily rows and 2,880 quote summaries after repair.

| Check | Expected | Observed |
|---|---|---|
| Scheduled day | One approval despite a lost reply | Attempt 2 returned `unchanged` and one SQL version remained |
| Stale delivery | Stop before Spark or SQL | Validation failed with quote lag 629 s and the approved ID stayed unchanged |
| Repaired day | New child of day one | Failed-only backfill 1 succeeded. PostgreSQL had two versions |
| Independent check | Same logical history across hosts | Local Spark and Linux Compose matched both IDs |
| Cleanup | No containers, volumes or networks bearing the project label | Runner confirmed cleanup after copying the result |

## 10. Acceptance

P8 passed in [the orchestration job](https://github.com/harshikbenz/MarketLake/actions/runs/50664842645/job/156335546738).
The [raw receipt](results/phase-8-airflow.json) records ten attempts.
In the initial and final arrays, values are the publication ID, SQL version
count, minute bars, daily bars and quote summaries, in that order. The
intentional failed day remains visible alongside the successful repair.

## 11. Failure diagnosis

The first [Compose job](https://github.com/harshikbenz/MarketLake/actions/runs/50664508330/job/156334511119)
started PostgreSQL but stopped during Airflow metadata migration. The
scheduler initializes an asynchronous database engine alongside the regular
one. The build now installs asyncpg 0.31.0 under the pinned constraints and
checks both database driver imports before creating the image.

An independent engine job on the second revision received HTTP 429 from
Maven Central during dependency setup. The [jar installer](../scripts/delta_jars.sh)
now falls back to Google's Maven Central mirror on a transport failure.
Both real mirror files matched the original SHA-256 pins. [Regression
tests](../tests/test_delta_jars.py) verify that corrupt bytes from either
source stop installation. The first metadata migration also logged a
missing Airflow log table while attempting to record its own invocation.
Schema creation completed and subsequent task state queries succeeded.

The local environment has no Docker or Airflow installation. Keep local
Spark evidence distinct from the container exercise. A stale input
exception and an injected post-commit failure are expected only in the
isolated exercise. Any unexpected failure fails the verification.

## 12. Learning

[Lesson and five exercises](learning/phase_8.md) · [Answers](learning/solutions.md)

## 13. Limits

One machine, synthetic feed-level freshness and a finite two-day schedule.
No production uptime, per-instrument completeness or external pager is claimed.
The exercise deletes its temporary databases after verification.

## 14. GitHub

[Implementation ab04782](https://github.com/harshikbenz/MarketLake/commit/ab04782)
and [driver fix 3bb198c](https://github.com/harshikbenz/MarketLake/commit/3bb198c)
are on main. The receipt is from the latter revision's successful Compose job.
[History](https://github.com/harshikbenz/MarketLake/commits/main/docs/phase-8.md)
and [Actions](https://github.com/harshikbenz/MarketLake/actions) show
revision-specific results.

## 15. Next

Measure worker loss, skew, scale and query performance in Phase 9.
