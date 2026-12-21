# MarketLake — Distributed Financial Market Data Lakehouse

Can a researcher reproduce the price they saw before a trade was corrected?
MarketLake preserves event revisions and defines how to rebuild a market snapshot at a chosen cutoff.
Start with the [guided lesson](docs/learning/README.md) or the [acceptance checklist](docs/acceptance.md).

## Status

| Phase | Scope | Gates | State |
|---|---|---|---|
| 0 | Contracts, exact reference example, environment, CI | P0-C, P0-R, EDU | **Done** |
| 1 | Seeded input, ingestion, Bronze and Silver | LH-A1, P1-R, EDU | **Done** |
| 2 | Gold, time travel, backfill and local recovery | LH-A2–A6 local, EDU | **Done** |
| 3 | Databricks jobs, Snowflake publication and recovery | P3-O, LH-A6 cloud, LH-A7 | **Offline verified, live optional** |
| 4 | Reproduction, public archive checks and performance | LH-A8, REAL | **Done locally** |
| 5 | Recovery demo, portfolio and release review | LH-A9, EDU | **Local audit verified** |
| 6 | Spark standalone on one host | P6, EDU | **Verified locally and in CI** |
| 7 | PostgreSQL publication, financial features and SQL | P7 | **Verified in Linux CI** |
| 8 | Airflow orchestration and containers | P8, EDU | **Verified in Linux CI** |
| 9 | Scale, performance and worker recovery | P9, EDU | Verified on one host and in Linux CI |
| 10 | Reproducible release and portfolio | P10 | Pending |

## Phase 9 · One million events and worker recovery

[Results and limits](docs/phase-9.md) · [Lesson](docs/learning/phase_9.md)

MarketLake published **one million synthetic events** across ten independent
daily snapshots. A single Spark query read all ten versions. Two workers
reduced the median time for the minute-keyed query from 644 to 534 ms
on one Mac and from 776 to 723 ms on the Linux runner. Both produced
the same 43,200 grouped results. Better partition balance alone did
not improve latency.
A separate worker-loss drill checked the retry and full replay. In
PostgreSQL a ten-row lookup touched four local buffers with a B-tree
versus 576 for a scan of the temporary copy. See the
[plans and trials](docs/results/phase-9-index.json).

## Phase 8 · Scheduled delivery and recovery

[Run the Airflow exercise](docs/phase-8.md) · [Lesson](docs/learning/phase_8.md) · [DAG](jobs/airflow/marketlake_daily.py)

With a local Docker Compose installation, run `make airflow-check` to
schedule two synthetic market days, exercise a lost commit response,
reject stale quotes, deliver the correction and backfill the second day.
The command uses a disposable database and no paid services.
The [verification record](docs/results/phase-8-airflow.json) shows two
approved versions, 2,880 minute bars, two daily bars and 2,880 quote
summaries. A deliberately stale delivery failed before publication.

## Phase 7 · PostgreSQL and research SQL

[Run the database check](docs/phase-7.md) · [Lesson](docs/learning/phase_7.md) · [SQL](sql/postgres/schema.sql)

The new publisher bulk loads approved snapshots into PostgreSQL and checks
each typed value before switching the current views. The financial view
keeps historical versions separate and breaks rolling windows at missing
minutes. Use `make pg-check` after generating the two input publications.
The [Linux integration job](https://github.com/harshikbenz/MarketLake/actions/runs/50644185950/job/156270943782)
verified 57,620 warehouse rows, three historical versions and 2,880
feature rows using a temporary PostgreSQL database.

## Phase 6 · One host, separate Spark workers

V1 now targets a **₹0 local deployment**. Databricks and Snowflake are
optional integrations. The revised [roadmap](ROADMAP.md) keeps the original
financial and recovery checks and adds independent PostgreSQL verification.

With the [engine prerequisites](docs/testing.md) and pinned Delta jars, run
`make cluster-check` from a fresh shell in the activated environment.
The check starts one master and two workers on loopback, runs the 100,000-event
publication, verifies each executor did work and stops the services.
Use the [standalone CLI](docs/testing.md) for your own manifests and backfills.
The [lesson](docs/learning/phase_6.md) explains the process boundaries.
The [report](docs/phase-6.md) includes the measured results and limitations.

## Phase 5 · Local release

[Release audit](docs/release.md) · [Ten-minute demo](docs/recovery-demo.md) · [Recovery lesson](docs/learning/phase_5.md) · [Portfolio and CV](docs/interview/portfolio.md)

With [Java, Python and cached Delta jars](docs/testing.md), run
`make recovery-demo`. The demo corrects a trade, interrupts the export
of a withdrawal, and recovers without exposing the partial publication.
It then reads the original version, rolls back and restores the latest
snapshot. [See the recorded prices](docs/results/phase-5-recovery.json).

The local release covers real Spark and Delta processing, offline
reproduction, verified research SQL and a separate public archive replay.
**Live Databricks and Snowflake verification is pending.** The [cloud
runbook](docs/cloud.md) lists the evidence needed for those optional integrations.

[Phase 0 verification](https://github.com/harshikbenz/MarketLake/actions/runs/49146512072)
passed on Python 3.11 and 3.12. The Java 17 integration job confirmed all three
volume and notional pairs using Spark 3.5.5, Delta 3.3.1, PyArrow 19.0.1 and DuckDB 1.3.2.
See the [development guide](AGENTS.md) for future phases.

## Phase 4 · Research and evidence

[Lesson](docs/learning/phase_4.md) · [Runbook](docs/research.md) · [Measurements](docs/performance.md) · [Report](docs/phase-4.md)

Use `make research-test` for all five SQL examples. With cached JVM
dependencies, `make reproduce` reruns the local checks and measurements in
a fresh directory. Use `make public-fetch` for the separate public replay.

- 100,000 synthetic events reached local approval in 27.26 seconds in the first run.
- A corrected publication took 10.64 seconds incrementally versus 16.23 seconds
  for a full rebuild, measured as medians over three trials per method.
- [64,062 Binance ETHBTC trades](docs/results/phase-4-public.json) yielded 2,851
  exact active one-minute bars. The other 29 minutes had no trades.

These are bounded local observations. Cloud performance remains unmeasured.

## Phase 3 · Verify a warehouse candidate

[Guided lesson](docs/learning/phase_3.md) · [Runbook](docs/cloud.md) · [Phase report](docs/phase-3.md)

Use `make cloud-plan` to inspect the proposed schemas without credentials.
With the engine installed, `make bridge-test` runs the Databricks job body
on local Spark. PyArrow and DuckDB [agreed on all 57,620 rows](docs/results/phase-3-bridge.json)
of the synthetic export. Snowflake retries have been simulated. The live
workspace, warehouse and recovery checks still need separate evidence.

## Phase 2 · Query a pinned snapshot

[Guided lesson](docs/learning/phase_2.md) · [Reproduction and recovery](docs/gold.md) · [Phase report](docs/phase-2.md)

With the [engine installed](docs/testing.md), run `make generate publish snapshot health`.
Three local Parquet exports preserve minute bars, daily bars and quote summaries.
A separate Python calculation [matched 57,620 rows](docs/results/phase-2-gold.json)
from 100,000 synthetic events. Run `make gold-test` for corrections, backfills and
interrupted publication. See Phase 4 for measured local timings.

## Phase 1 · Reproducible ingestion

[Read the guided lesson](docs/learning/phase_1.md) · [Verification report](docs/phase-1.md)

Run `make generate inspect` to build and inspect a seeded 100,000-record file.
After [setting up Spark](docs/testing.md), run `make ingest` to persist Bronze,
quarantine, Silver and batch quality. Run `make integration` for the small Delta
tests or `make audit-replay` for the isolated full-size fixture. Three submissions
[left all four tables unchanged](docs/results/phase-1-replay.json) after the first.
Phase 4 separately checks public spot archives. Cloud publication is pending.

## Five-minute demo

From the repository root with Python 3.11 or 3.12 and Make, run these commands.
No packages, credentials or downloads are required for the reference exercise.

```sh
make demo
make test
```

Read [the four events](fixtures/events.jsonl) in order. Predict how revising T1 and
retracting T2 will change volume. The demo reconstructs the minute at three receipt
cutoffs and compares it to [hand calculations](fixtures/expected.json). Expect VWAPs
of 100.66666667, 101.33333333 and 102.00000000. Then run the shuffle test and
explain why arrival order cannot decide the winning price.

The Python example covers one trade minute in memory. The separate [runtime check](docs/testing.md)
exercises Spark, Delta, Parquet and DuckDB on that fixture. Phase 1 adds the verified local file path described above.

## Explore

- [Requirements and data contracts](docs/specification.md) · [architecture and design](docs/architecture.md)
- [Roadmap](ROADMAP.md) · [handoff and limitations](STATUS.md) · [verification](docs/testing.md)
- [Learning path and code map](docs/learning/README.md) · [interview practice](docs/interview/README.md)
- [Phase 0 report](docs/phase-0.md) · [GitHub Actions](https://github.com/harshikbenz/MarketLake/actions)
