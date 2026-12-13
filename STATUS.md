# Engineering handoff

**Phase 2 verified locally. Phase 3 is next.** Start by checking the [latest
workflow](https://github.com/harshikbenz/MarketLake/actions) against main.
Read the [acceptance ledger](docs/acceptance.md), [Phase 2 results](docs/phase-2.md)
and [publication contract](docs/gold.md). Keep the single-writer local namespace
separate from the upcoming Databricks job. First build a bounded job entry point,
dry-run config and transfer bridge. Then verify Snowflake candidates and switch the
pointer conditionally. Real cloud tests require account, namespace, storage,
runtime limits and an explicit spending cap. No cloud work is verified yet.

[Phase 0](docs/phase-0.md) defined event contracts. [Phase 1](docs/phase-1.md)
added verified ingestion. Phase 2 added exact Gold views, a frozen synthetic
instrument catalog, two-clock queries, queue holds, local publication, backfill
parity and recovery tests. Twenty offline tests, eleven Spark/Delta tests,
the prior runtime probe and the full-size local raw comparison passed.
The [learning index](docs/learning/README.md) covers all three phases.
A local release still needs LH-A8 and public-data verification in Phase 4.
No performance, real-feed or cloud claims yet.

## Continuation protocol

Read README, this file, gates, [design](docs/architecture.md), tests, learning coverage,
latest commits and current CI. Resume the first outstanding task. Use hybrid development.
Explain major choices and mathematics. Build independently, keep substantial lessons
and interview answers with each phase, test against independent examples and update
the phase report and trackers. Resolve failed checks before marking done. Keep
synthetic data the default and sensitive material outside Git. Defer V2 and V3 per
[roadmap](ROADMAP.md). Require explicit budget and account details before cloud work.
