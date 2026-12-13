# MarketLake

Can a researcher reproduce the price they saw before a trade was corrected?
MarketLake preserves event revisions and defines how to rebuild a market snapshot at a chosen cutoff.
Start with the [guided lesson](docs/learning/README.md) or the [acceptance checklist](docs/acceptance.md).

## Status

| Phase | Scope | Gates | State |
|---|---|---|---|
| 0 | Contracts, exact reference example, environment, CI | P0-C, P0-R, EDU | **Done** |
| 1 | Seeded input, ingestion, Bronze and Silver | LH-A1–A3 | Pending |
| 2 | Gold, time travel, backfill and local recovery | LH-A4–A6 local | Pending |
| 3 | Databricks jobs, Snowflake publication and recovery | LH-A6 cloud, LH-A7 | Pending |
| 4 | Reproduction, public archive checks and performance | LH-A8, REAL | Pending |
| 5 | Cloud evidence, portfolio and final audit | LH-A9, EDU | Pending |

[Phase 0 verification](https://github.com/harshikbenz/MarketLake/actions/runs/49146512072)
passed on Python 3.11 and 3.12. The Java 17 integration job confirmed all three
volume and notional pairs using Spark 3.5.5, Delta 3.3.1, PyArrow 19.0.1 and DuckDB 1.3.2.
See the [development guide](AGENTS.md) for future phases.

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
exercises Spark, Delta, Parquet and DuckDB on that fixture. A complete ingestion pipeline,
published research datasets and cloud deployments belong to later phases.

## Explore

- [Requirements and data contracts](docs/specification.md) · [architecture and design](docs/architecture.md)
- [Roadmap](ROADMAP.md) · [handoff and limitations](STATUS.md) · [verification](docs/testing.md)
- [Learning path and code map](docs/learning/README.md) · [interview practice](docs/interview/README.md)
- [Phase 0 report](docs/phase-0.md) · [GitHub Actions](https://github.com/harshikbenz/MarketLake/actions)
