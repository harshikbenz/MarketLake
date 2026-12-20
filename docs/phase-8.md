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

## 10. Acceptance

P8 requires actual scheduler and backfill states, a retried warehouse
task, one failed stale validation, matching approvals and scoped cleanup.
See the [ledger](acceptance.md) for verification status.

## 11. Failure diagnosis

The first [Compose job](https://github.com/harshikbenz/MarketLake/actions/runs/50664508330/job/156334511119)
started PostgreSQL but stopped during Airflow metadata migration. The
scheduler initializes an asynchronous database engine alongside the regular
one. The build now installs asyncpg 0.31.0 under the pinned constraints and
checks both database driver imports before creating the image.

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

[History](https://github.com/harshikbenz/MarketLake/commits/main/docs/phase-8.md)
and [Actions](https://github.com/harshikbenz/MarketLake/actions) show
revision-specific results.

## 15. Next

Measure worker loss, skew, scale and query performance in Phase 9.
