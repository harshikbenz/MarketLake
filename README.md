# MarketLake

**A financial market data lakehouse for reproducible research** · V1.1.0

A trade changes after a researcher has calculated a price. Can they recover
both yesterday's answer and today's correction? MarketLake keeps the original
deliveries, resolves each revision and lets readers pin a complete result.
A failed export leaves the last approved version available.

[Five-minute walkthrough](docs/interview/portfolio.md#five-minute-technical-walkthrough) · [Setup](docs/testing.md) · [Architecture](docs/architecture.md) · [Lessons](docs/learning/README.md) · [Release audit](docs/phase-10.md)

## Rebuild real market data

**7,552,229 Binance spot trades** across BTC/USDT, ETH/USDT and SOL/USDT
yielded 7,200 one-minute bars. Every bar matched the exchange on all four
prices, base volume and trade count. Two Spark workers ran on one host.

After [environment setup](docs/testing.md#integration-environment), run
`make spot-study`. It downloads the pinned files once and keeps the ZIPs,
Delta trades and Parquet minutes under `work/spot`. An unchanged rerun
verifies the files without launching Spark. [Dates, SQL and scheduling](docs/phase-11.md)
· [Raw results](docs/results/phase-11-real.json) · [Lesson](docs/learning/phase_11.md)

## See a price change

With Make and Python 3.11 or 3.12, run these commands at the repository root.
The reference exercise needs only the standard library.

```sh
make demo
make test
```

Read [four input lines](fixtures/events.jsonl). At each cutoff, resolve the
latest visible revision of each trade before summing price × quantity.

| What the collector has seen | Lots | Notional | Minute VWAP |
|---|---:|---:|---:|
| 10 lots at 100 and 20 at 101 | 30 | 3,020 | 100.66666667 |
| First trade corrected to 102 | 30 | 3,040 | 101.33333333 |
| Second trade withdrawn | 10 | 1,020 | 102.00000000 |

The [recovery demo](docs/recovery-demo.md) interrupts the last export.
Watch the price stay at 101.33333333 until the retry succeeds, then query the
original version. [Expected values](fixtures/expected.json) · [Observed history](docs/results/phase-5-recovery.json)

## How the data moves

```mermaid
flowchart TD
    A["Daily JSONL and manifest"] --> B["Validate source and freshness"]
    B --> C["Bronze · original records"]
    C --> D["Quarantine and quality counts"]
    C --> E["Silver · revision history"]
    E --> F["Resolve at cutoff"]
    I["Instrument history"] --> F
    F --> G["Gold · trade bars and spreads"]
    G --> P["Approved Parquet snapshot"]
    P --> Q["DuckDB research queries"]
    P --> R["PostgreSQL transaction"]
    R --> S["Versioned SQL features"]
```

PySpark processes Delta tables. Standalone mode runs a master and one or
two worker processes on **one machine**. The Airflow exercise schedules
UTC days in Docker Compose. Its tasks pass immutable IDs and check the
PostgreSQL reader after publication. A single writer owns the lake. The
database has a separate transaction and reader pointer.

## Verified results

| Experiment | Observation | Evidence |
|---|---|---|
| Real spot archives | Five symbol-days, 7,552,229 executions and 7,200 matched minutes verified in PostgreSQL. | [Real data study](docs/phase-11.md) |
| Daily catch-up | Adding 3,988,430 trades took 50.45 s against 85.01 s for the full five partitions. A two-run build from empty took 101.00 s. One cached Linux trial. | [Timings and scope](docs/phase-11.md#cached-full-build-and-daily-update-on-one-linux-runner) |
| Scale and replay | **1,000,000 synthetic events** across ten distinct daily snapshots. All ten publication IDs matched on macOS and Linux. | [Raw trials and controls](docs/phase-9.md) |
| Worker loss | Spark retried an interrupted partition on the surviving executor. All eight partition results matched a second execution. | [Linux task evidence](docs/results/phase-9-linux-loss.json) |
| Incremental correction | Median publication time was **11.45 s** for a one-day repair versus **14.78 s** for a full two-day rebuild. Three trials each, identical final results. | [Local timings](docs/results/phase-10-measurements.json) |
| Public market data | **64,062 ETHBTC trades** on two UTC dates yielded 2,851 exact active one-minute bars and 29 inactive minutes. | [Binance comparison](docs/results/phase-4-public.json) |
| SQL serving | A separate 100,000-event fixture produced 57,620 reconciled SQL rows. One instrument supplied 2,880 feature checks. | [PostgreSQL tests](tests/postgres_engine.py) |
| Orchestration | A post-commit retry preserved one approval. Stale quotes stopped the next day until a corrected delivery and backfill. | [Airflow exercise](docs/phase-8.md) |

Adding the minute to the partition key improved balance but increased
median query latency on both hosts at a fixed worker count. The [study](docs/phase-9.md) records both results. Repeated
queries and replays are excluded from unique event counts.

## Run the platform

Follow [the installation guide](docs/testing.md) for the locked Python
environment, Java 17 and pinned Delta jars. Choose a fresh run directory
for each command. The complete local exercise also needs PostgreSQL server
binaries and Docker Compose.

```sh
export MARKETLAKE_DELTA_JARS="$(bash scripts/delta_jars.sh)"
make check research-test
make recovery-demo RUN_DIR=work/demo-01
make verify-v1 RUN_DIR=work/verification-01
```

For specific investigations, run [the scale experiment](docs/phase-9.md#7-run),
[rebuild from cached public archives](docs/release.md#how-to-verify-locally)
or [publish your own manifest](docs/testing.md#use-standalone-workers-on-your-own-manifests).
GitHub Actions installs the engine and exercises the schedule on separate
Linux runners. The longer scale job runs on manual dispatch or a push
whose commit message contains `[scale]`.

## Scope and reading guide

V1 needs no paid service, hosted account or trading credentials. Each core
JSONL manifest is bounded at 100,000 events. The million-event study combines
ten independent histories. It does not demonstrate one atomic million-row
write or protection against a host outage. Public archives validate
historical bars. They cannot reconstruct when a live collector saw a trade.

| Phases | Engineering work | Where to start |
|---|---|---|
| 0–2 | Contracts, ingestion, revisions and publication | [Specification](docs/specification.md), [ingestion](docs/ingestion.md), [Gold](docs/gold.md) |
| 3–5 | Optional adapters, query design, public validation and recovery | [Cloud boundaries](docs/cloud.md), [research SQL](docs/research.md), [initial audit](docs/release.md) |
| 6–8 | Standalone workers, PostgreSQL and scheduled delivery | [Spark](docs/phase-6.md), [SQL](docs/phase-7.md), [Airflow](docs/phase-8.md) |
| 9–10 | Benchmarks, worker recovery and release verification | [Performance study](docs/phase-9.md), [V1 audit](docs/phase-10.md) |
| 11 | Binance archives, persistent Delta, scheduled catch-up and daily SQL | [V1.1 walkthrough](docs/phase-11.md) |

The optional Databricks and Snowflake adapters have local tests. Hosted
execution remains unverified. V2 research APIs and V3 streaming are
[future work](ROADMAP.md).

[Acceptance ledger](docs/acceptance.md) · [Project status](STATUS.md) · [Interview guide](docs/interview/README.md) · [GitHub Actions](https://github.com/harshikbenz/MarketLake/actions)
