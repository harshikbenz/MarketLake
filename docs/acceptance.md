# Acceptance ledger

The revised V1 requires the original local checks, the educational gate and
P6–P10 below. The original cloud portions of LH-A6, LH-A7 and LH-A9 remain
optional, unverified provider tests. PostgreSQL has separate evidence for
recovery and reconciliation. No cloud account is needed.

| Gate | Phase | Exact pass condition | Verification and evidence | State |
|---|---|---|---|---|
| P0-C | 0 | Three exact totals in all 24 input orders, tripled, and all boundary tests pass | [Unit suite](../tests/test_contracts.py) and make demo | Passed locally |
| P0-R | 0 | Pinned environment installs, static checks pass, Delta version 0 reads four revisions and all three Parquet aggregates match in DuckDB | [Engine job](https://github.com/harshikbenz/MarketLake/actions/runs/49146512072/job/151183340374) and make runtime | Passed in CI |
| LH-A1 | 1 | Every physical row traceable, exclusive counts balance, invalid/conflict reasons retained | [Physical audit](../tests/delta_ingestion.py) checks raw bytes, line numbers and reasons | Passed locally |
| P1-R | 1 | Three deliveries leave all four ingestion tables identical. Disputes block current reads, corrections and withdrawals yield expected winners | [Replay audit](results/phase-1-replay.json) and [tests](../tests/delta_ingestion.py) | Passed locally |
| LH-A2 | 1–2 | Three submissions leave identical Silver and Gold keys and values, no serving duplicates | [Retry and key checks](../tests/publications.py), [warehouse retries](../tests/postgres_engine.py) | Passed locally, cloud serving separate |
| LH-A3 | 1–2 | Golden VWAPs match, older revisions lose, moving or retracting the last trade removes the old bar | Replay [fixture](../fixtures/events.jsonl) and [move buckets](../tests/gold_engine.py) | Passed locally |
| LH-A4 | 2 | Later corrections leave earlier receipt queries and exports unchanged | [Pinned exports](../tests/publications.py) and [receipt tests](../tests/gold_engine.py) | Passed locally |
| LH-A5 | 2 | Fresh rebuild equals incremental snapshot for sorted and shuffled input, including queued old corrections | [Bidirectional multiset comparison](../tests/publications.py) after replay | Passed locally |
| LH-A6 | 2–3 | Recover after Bronze, Silver, partial export, warehouse load and pointer switch with zero exposed partial candidates or duplicate rows | [Lake failure tests](../tests/publications.py) and [PostgreSQL failure tests](../tests/postgres_engine.py) | Five core failures passed. Optional Snowflake checks pending |
| P3-O | 3 | Local Spark job produces a corrected bar and empty quotes, readers agree exactly and simulated retries preserve approvals | [Local job test](../tests/bridge_engine.py), [protocol tests](../tests/test_bridge.py) and [typed comparison](results/phase-3-bridge.json) | Passed locally |
| LH-A7 | 3 | Actual Databricks export and Snowflake candidate agree exactly | Retain run and query IDs with zero differing canonical rows | Pending |
| LH-A8 | 4 | Fresh offline run reproduces approved local outputs and local gates, retaining hashes, time and memory | [Fresh receipt and hashes](results/phase-10-local.json), [panel test](../tests/research_sql.py), [memory scope](performance.md) | Passed locally |
| REAL | 4 | Verify archive checksums, document units and reconcile matching, missing and differing minutes against official candles | [Four archives](results/phase-4-public.json), [units and investigation](research.md) | Passed for two ETHBTC days |
| P5-L | 5 | Stable content IDs across retries and independent rebuilds, verified rollback and restoration, a complete local audit | [Recovery](results/phase-5-recovery.json), [reproduction](results/phase-5-audit.json), [review](release.md) | Passed locally |
| LH-A9 | 5 | Real cloud rerun, correction, recovery and cleanup verified | Retain job and query IDs, actual usage and scoped cleanup receipt | Pending |
| P6 | 6 | Compare one and two standalone workers with the pinned 100k output. Require successful publication tasks from each executor | [Receipts and method](phase-6.md) | Passed locally and in CI |
| P7 | 7 | Exact PostgreSQL rows, versioned publication, safe retries after load and switch, historical SQL and checked financial features | [PostgreSQL integration suite and plan](phase-7.md) | [Passed in Linux CI](https://github.com/harshikbenz/MarketLake/actions/runs/50644185950/job/156270943782) |
| P8 | 8 | Local container deployment, Airflow backfill, retry and visible freshness failure | [Isolated orchestration run](phase-8.md), [receipt](results/phase-8-airflow.json) | Passed in Linux CI |
| P9 | 9 | Worker loss and replay, profile scale, skew and indexed queries, record achieved volume and limits | [Study and raw evidence](phase-9.md), [SQL job](https://github.com/harshikbenz/MarketLake/actions/runs/50717961909/job/156503384777) | Passed locally and in Linux CI |
| P10 | 10 | Fresh end-to-end execution, cleanup, final lessons, evidence-based CV and walkthrough | [Final audit](phase-10.md), [joined checks](../scripts/verify_v1.py), [portfolio](interview/portfolio.md) | Passed for the revised core |
| P11 | 11 | Verify 5–10 million trades, reconcile every minute, persist and resume by day, verify SQL replay | [Receipts and checks](phase-11.md) | Passed locally and in Linux CI |
| EDU | Every phase | Lesson covers theory, changed files, choices, traced example, tests, exercises, solutions, interview and checklist. Review against actual output and verify links | [Coverage](learning/README.md), make test and manual phase review | Phases 0–11 reviewed |
