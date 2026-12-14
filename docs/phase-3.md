# Phase 3 report · Warehouse publication

## Outcome

The local Spark job and offline publication checks passed. Real Databricks
and Snowflake execution remain open. The purpose of this phase is to prevent
an incomplete transfer or a lost acknowledgement from changing the results
seen by a researcher. The [lesson](learning/phase_3.md) traces the transaction
and the [runbook](cloud.md) separates local checks from the live trial.

| Files | Change |
|---|---|
| [Config](../configs/cloud.json), [job](../jobs/databricks/job.json), [entry point](../jobs/databricks/smoke.py) | Bound the inputs and generate one independently validated publication per job run |
| [Downloader](../scripts/download_bundle.py), [plan and publisher](../scripts/cloud_smoke.py) | Verify account scope and a trusted job receipt, inspect a dry run or explicitly request a transfer |
| [Bridge](../src/marketlake/bridge.py), [warehouse](../src/marketlake/warehouse.py), [setup](../sql/snowflake/setup.sql), [copy](../sql/snowflake/copy.sql), [approval](../sql/snowflake/publish.sql) | Typed comparison, named internal stage, temporary loads, conditional approval, read-back and retry |
| [Protocol tests](../tests/test_bridge.py), [engine test](../tests/bridge_engine.py), Makefile, workflow | Add offline regressions and run the job function under local Spark in CI |
| Documentation, ignore list, link checker | Teach the transaction boundary, exclude private config and require a permanent lesson |

## Verification

Run `make check bridge-test` after [environment setup](testing.md). Use the
[offline bundle instructions](cloud.md) to repeat the full-size comparison
against the Phase 2 export. Counts below refer to the local environment,
CPython 3.12.6, Java 17, Spark 3.5.5 and Delta 3.3.1.

| Check | Expected | Observed |
|---|---|---|
| Offline suite, Ruff and strict mypy | No failures | 26 tests passed, clean lint and types |
| Initial batch and correction through the job body | One minute and day, zero quotes, final VWAP 102 | Passed on local Spark. Also rejected a row cap of one and damaged daily file |
| [Typed comparison](results/phase-3-bridge.json) | Every exported value identical for the same ID | PyArrow 19.0.1 and DuckDB 1.3.2 agreed on 28,800 minutes, 20 daily bars and 28,800 quote rows |
| Simulated warehouse | Old pointer after interrupted load, rollback on rejected switch, no duplicated inserts after lost acknowledgement | Passed. Retry used three total insert statements across all attempts |
| Live clients, workspace job and SQL | Actual run and query IDs, verified serving rows, cost and cleanup records | Pending |

A review found that rejecting all skipped uploads could block replay. The
loader now allows a skipped transfer through to forced COPY and full value
checks. Tests reject errors, changed bytes and count mismatches. During
local checks PyArrow reported restricted CPU probes and PySpark reported
socket resource warnings. Both tests and numeric comparisons completed.

## Gate decision and handoff

P3-O passed. The lesson, [solutions](learning/solutions.md), [interview](interview/README.md)
and local links cover the implemented path. LH-A6's two cloud failures,
LH-A7, LH-A9 and their live learning evidence remain outstanding. A
single publisher, a trusted job receipt and bounded client memory are
design assumptions. Neither transfer throughput nor billing has been measured.

The [commit history](https://github.com/harshikbenz/MarketLake/commits/main/docs/phase-3.md)
identifies this increment. Inspect the matching [Actions run](https://github.com/harshikbenz/MarketLake/actions)
for remote regression status. CI uses no provider credentials. Next, collect
real receipts under an authorized budget or continue independent Phase 4
work on offline reproducibility, research SQL and archive verification.
