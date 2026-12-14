# Engineering handoff

**Phase 4 verified locally. Phase 5 is next.** Check [Actions](https://github.com/harshikbenz/MarketLake/actions)
against main. Read the [acceptance ledger](docs/acceptance.md), [Phase 4 report](docs/phase-4.md),
[quality and timings](docs/performance.md), [research runbook](docs/research.md)
and [learning index](docs/learning/README.md). The local and public results
are separate from all cloud claims.

[Phase 0](docs/phase-0.md) defined contracts. [Phase 1](docs/phase-1.md)
added ingestion. [Phase 2](docs/phase-2.md) added Gold, historical views,
backfill and local recovery. [Phase 3](docs/phase-3.md) provided the bounded
job and warehouse protocol. Its [CI](https://github.com/harshikbenz/MarketLake/actions/runs/49209489628)
passed with local Spark and a simulated warehouse. Phase 4 added five SQL
queries, an independent daily panel check, public data reconciliation and
measurements. [Fresh reproduction](docs/results/phase-4-reproduction.json)
passed both logical comparisons. [Binance](docs/results/phase-4-public.json)
matched on all 2,851 active ETHBTC minutes in two UTC days.

Start Phase 5 with the ten-minute recovery demonstration, requirement and
education audit and evidence-based portfolio material. Keep live LH-A6,
LH-A7 and LH-A9 open. Follow the [cloud runbook](docs/cloud.md) when explicit
budget, account, namespace, volume, warehouse and runtime limits are available.
No live provider checks or scale claims beyond the measured fixtures.

## Continuation protocol

Read README, this file, gates, [design](docs/architecture.md), tests, learning coverage,
latest commits and current CI. Resume the first outstanding task. Use hybrid development.
Explain major choices and mathematics. Build independently, keep substantial lessons
and interview answers with each phase, test against independent examples and update
the phase report and trackers. Resolve failed checks before marking done. Keep
synthetic data the default and sensitive material outside Git. Defer V2 and V3 per
[roadmap](ROADMAP.md). Require explicit budget and account details before cloud work.
