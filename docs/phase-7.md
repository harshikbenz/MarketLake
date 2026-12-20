# Phase 7 · PostgreSQL serving and financial SQL

## 1. Objective

Reconcile a real SQL database with approved Spark results, test reader
visibility during retries and expose time-aware research features.

## 2. Functionality

Versioned bars, daily totals and quotes, current views, exact row checks,
single-transaction approval, historical reads, simple returns, five-return
sample volatility, notional and event-weighted spread.

## 3. Files

| File | Responsibility and change |
|---|---|
| [SQL schema](../sql/postgres/schema.sql) | Version keys, checks, current views and window calculations |
| [Publisher](../src/marketlake/postgres.py), [command](../scripts/pg_publish.py) | Approved input, COPY, readback, pointer and idempotent retry |
| [Database runner](../scripts/pg_check.py), [tests](../tests/postgres_engine.py) | Create a private socket-only database, exercise failure boundaries and remove it |
| [Financial example](../tests/feature_sql.py) | Independently exercise the analytical SELECT in DuckDB |
| [Lock](../requirements.lock), [Make](../Makefile), [CI](../.github/workflows/ci.yml) | Pin the driver and run verification after Spark |

## 4. Concepts

Composite indexes, temporal keys, transactions, isolation, COPY, conditional
updates, window functions, sample standard deviation and missing observations.

## 5. Decisions

A single PostgreSQL transaction holds a row lock through candidate validation
and approval. With bounded inputs this avoids a separate staging service.
It increases lock time. Each publication stores a full copy for historical
access. Only a dedicated project schema is allowed.

## 6. Walkthrough

Read a pinned publication. Match the current warehouse ID to its parent.
Load and compare all three tables. Commit the pointer update. Replaying
the same candidate verifies metadata and rows again. The second connection
observes committed results. See the [lesson](learning/phase_7.md).

## 7. Commands

Use the [engine setup](testing.md) with the updated lock and a local
PostgreSQL server installation providing pg_config, initdb and pg_ctl.
Run as an ordinary OS user. Set PG_BINDIR if server tools are outside the
directory reported by pg_config. Each command below needs a fresh output
directory. Already verified input runs can be reused.

```sh
export MARKETLAKE_DELTA_JARS="$(bash scripts/delta_jars.sh)"
make research-test
make cluster-check RUN_DIR=work/standalone-two
make recovery-demo RUN_DIR=work/phase7-demo
make pg-check RUN_DIR=work/phase7-db
```

The last command initializes a temporary local server with TCP disabled.
It uses a private socket directory and disposes of the database at the
end. Inspect the resulting `work/phase7-db/verified.json` after exit zero.
Use `PG_SMOKE` and `PG_DEMO` to override the two input paths. The destructive
test fixture belongs only in this disposable database.

For a persistent local database of your own, use the following command
with the actual socket directory and database name. Create a fresh project
schema once. Omit `--initialize` for replays. For a chain, specify each
`--publication ID` in parent order. Credentials stay in local client settings.

```sh
PYTHONPATH=src python3 scripts/pg_publish.py work/standalone-two/smoke \
  --socket /tmp --database research --schema marketlake_lab --initialize
```

## 8. Example

The [small price sequence](../tests/feature_sql.py) gives returns +10%,
−10%, 0, 0, 0 and sample volatility 0.07071068. A skipped minute then
makes both metrics NULL. The local DuckDB calculation over 28,800 bars
produced 28,790 one-minute returns and 28,750 complete volatility windows.

## 9. Testing

| Check | Required observation | Evidence |
|---|---|---|
| Hand-calculated query | Six prices and a gap reproduce the expected features | Passed locally in DuckDB |
| PostgreSQL recovery | Five reader observations, exactly three historical versions | Passed in CI, test_history |
| Full load and retry | 57,620 typed rows, 2,880 checked feature rows, ten range results and tamper detection | Passed in CI, test_scale |
| Schema and transaction guards | Reject public, existing and nested initialization | Passed in CI, test_schema_guards |

## 10. Gate

P7 passed on PostgreSQL 18.7 in the [Linux engine job](https://github.com/harshikbenz/MarketLake/actions/runs/50644185950/job/156270943782).
The [recorded receipt and EXPLAIN plan](results/phase-7-postgres.json) show
28,800 minute bars, 20 daily bars and 28,800 quote summaries, followed
by cleanup of the temporary database. The second reader observed
100.66666667, 100.66666667, 101.33333333, 102 and 102. Exactly three
versions survived the two interruptions. All 2,880 feature rows for I1
matched the test, including the one-nanosecond cutoff check.

The measured ten-minute query used a forward index scan on
`minutes_pkey`. It returned ten rows, hit seven shared buffer blocks and
read zero shared blocks from disk. The 0.041 ms execution time excludes
planning and client transport. A warm observation cannot establish an
improvement over a different layout.

## 11. Issues and resolution

The Mac sandbox blocked the shared memory request during initdb. The
integration job uses a disposable PostgreSQL server on Ubuntu. No external
database service or payment is involved.

## 12. Learning

Read [Phase 7](learning/phase_7.md), calculate the example and complete
the five exercises before checking [solutions](learning/solutions.md).

## 13. Limits

The transfer reads at most 100,000 exported rows into memory. The tests use
exception injection. The feature cutoff uses lake availability. PostgreSQL
commit time is a separate observation. No index speedup is claimed.

## 14. GitHub

[Commit d2087be](https://github.com/harshikbenz/MarketLake/commit/d2087be)
passed [all three jobs](https://github.com/harshikbenz/MarketLake/actions/runs/50644185950).
The PostgreSQL receipt above comes from that revision.

## 15. Next

Connect the verified publisher to the local Airflow graph and exercise a
retry using the same publication ID.
