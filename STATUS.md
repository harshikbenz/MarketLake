# Engineering handoff

**Phase 3 offline checks passed. Cloud verification is pending.** Compare
the [latest workflow](https://github.com/harshikbenz/MarketLake/actions) to main.
Read the [gate ledger](docs/acceptance.md), [Phase 3 report](docs/phase-3.md),
[runbook](docs/cloud.md) and [learning index](docs/learning/README.md).
The job transformation ran locally. Snowflake sessions were simulated.
Real provider runs require an explicit budget, accounts, dedicated namespace,
volume, warehouse and runtime bounds. Never place credentials in Git.
Retain query and run IDs for LH-A6, LH-A7 and LH-A9 when authorized.

[Phase 0](docs/phase-0.md) defined contracts. [Phase 1](docs/phase-1.md)
added ingestion. [Phase 2](docs/phase-2.md) added Gold, time-aware joins,
backfill and local recovery. [Phase 2 CI](https://github.com/harshikbenz/MarketLake/actions/runs/49153337760)
passed after pinning the Delta dependencies. The Phase 3 local suite adds
six offline tests and one Spark job test. Two readers agreed on all 57,620
rows of the saved local export. Keep the single-writer boundary in place.

The next independent work is Phase 4. Start with the five research SQL
queries and a hand-verified daily panel, then fresh reproduction, benchmark
measurements and public archive checks. Keep all cloud gates open until
actual provider trials pass. No real-feed or performance claims yet.

## Continuation protocol

Read README, this file, gates, [design](docs/architecture.md), tests, learning coverage,
latest commits and current CI. Resume the first outstanding task. Use hybrid development.
Explain major choices and mathematics. Build independently, keep substantial lessons
and interview answers with each phase, test against independent examples and update
the phase report and trackers. Resolve failed checks before marking done. Keep
synthetic data the default and sensitive material outside Git. Defer V2 and V3 per
[roadmap](ROADMAP.md). Require explicit budget and account details before cloud work.
