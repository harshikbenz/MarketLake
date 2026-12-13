# Engineering handoff

**Phase 1 verified locally. Phase 2 is next.** Start with exact minute and daily
trade bars, quotes and active coverage over resolved revisions. Test moving and
retracting a last trade, then replay the Gold snapshots. LH-A2 and LH-A3 still
require these downstream checks. Follow the [acceptance ledger](docs/acceptance.md).
Check the [latest CI run](https://github.com/harshikbenz/MarketLake/actions)
on main before resuming.

[Phase 0](docs/phase-0.md) defined the event contract and reference.
[Phase 1](docs/phase-1.md) added verified JSONL ingestion and four Delta tables.
The local runtime now works with Java 17, installed jars and the pinned environment
in [testing](docs/testing.md). Eighteen offline tests, five Delta tests and the
100,000-record replay passed. The [learning index](docs/learning/README.md)
covers both phases. Keep the single-writer limit. No publication, production
benchmark, public archive integration or cloud run has been verified.

## Continuation protocol

Read README, this file, gates, [design](docs/architecture.md), tests, learning coverage,
latest commits and current CI. Resume the first outstanding task. Use hybrid development.
Explain major choices and mathematics. Build independently, keep substantial lessons
and interview answers with each phase, test against independent examples and update
the phase report and trackers. Resolve failed checks before marking done. Keep
synthetic data the default and sensitive material outside Git. Defer V2 and V3 per
[roadmap](ROADMAP.md). Require explicit budget and account details before cloud work.
