# Releases and milestones

Each phase adds a runnable example, independent test, lesson, exercises, answers and
report. Use the [gate table](docs/acceptance.md) for decisions. Following the PDF,
optimization follows the reference and the implementation ends with a separate audit.

| V1 phase | Build in order | What the learner should be able to do |
|---|---|---|
| 0 | Schemas, fixture, reference, engine probe, CI | Trace a correction and explain three clocks |
| 1 | Seeded generator, manifests, physical ledger, quarantine, revision merge | Account for every input row and prove replay safety |
| 2 | Resolved snapshots, minute and daily trades, spreads, dimensions, reruns, backlog | Repair an emptied minute and recover from partial writes |
| 3 | Databricks job and storage bridge, Snowflake stage, load, views and pointer | Trace a failed publication and reconcile exact values |
| 4 | Offline reproduction, SQL suite, controlled timings, Binance adapter and candle comparison | Interpret execution plans, coverage and discrepancies |
| 5 | Local release audit, recovery demonstration, portfolio | Demonstrate limits with evidence and defend trade-offs |
| 6 | Spark standalone, executor task evidence and baseline parity | Distinguish local threads from processes and validate financial results |
| 7 | PostgreSQL staging, reconciliation, history, indexed SQL and derived financial metrics | Recover load and approval failures, avoid look-ahead and interpret plans |
| 8 | Airflow orchestration, containers, health and alerts | Schedule, backfill and repeat an isolated run from a clean setup |
| 9 | Benchmark 1–5 million events if feasible, worker loss, skew and layout | Measure resource limits, speedup and recovery without extrapolation |
| 10 | Fresh zero-cost reproduction, audit and interview material | Trace every CV claim to a verified result |

The revised V1 uses only no-cost local components. Databricks and Snowflake
are optional learning integrations. Phase 3 scripts can be reviewed without credentials. Live checks remain open until
executed. V1 deliverables include five research queries (minute range, daily notional
ranking, spread and coverage, publication diff and as-of daily panel with availability
and adjustment convention), quality and performance reports, a ten-minute recovery
demo, interview pack and evidence-based CV bullets.

## Deferred by agreement

* V2 builds on verified snapshots with a feature registry, point-in-time windows,
  dependency-aware updates, Python SDK, FastAPI and notebooks.
* V3 adds alternative bars, Kafka replay, Structured Streaming and an interactive
  dashboard after batch parity is established. No live execution or trading claims.
