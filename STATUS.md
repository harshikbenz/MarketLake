# Engineering handoff

**MarketLake V1.1.0** · Historical Binance spot data on the zero-cost batch platform.
The [Phase 11 report](docs/phase-11.md) covers the new archive pipeline.
Use [the final audit](docs/phase-10.md), [acceptance ledger](docs/acceptance.md)
and [Actions](https://github.com/harshikbenz/MarketLake/actions) to check a
particular revision. Start learning with [the phase index](docs/learning/README.md).

## What was verified

- The [real study](docs/results/phase-11-real.json) covers 7,552,229 trades
  across five symbol-days and 7,200 matching bars. [Linux SQL replay](docs/results/phase-11-linux.json)
  verified the same values. The V1.1 scheduler is opt-in. Keep its persistent directory
  and checkpoints between runs.
- A fresh macOS checkout reran ingestion, Gold, historical reads, the
  correction benchmark, recovery, research queries and cached public
  replay. [Local receipt](docs/results/phase-10-local.json)
- Fresh Linux jobs installed the locked dependencies, exercised two
  Spark workers, interrupted a task and verified PostgreSQL transactions.
  The Docker Compose exercise ran Airflow, checked the lost response,
  stale-day rejection, repair and backfill, then removed its isolated
  resources. [Verification commands](docs/testing.md)
- Two independent one-host experiments reproduced the same ten daily
  approvals and grouped results for a million synthetic events.
  [Measurements and limits](docs/phase-9.md)

## Maintenance

Keep the 100,000-row JSONL manifest limit, one writer per lake, immutable
approvals and the composite SQL key. Compare the same financial history
before evaluating timings. Retain all prior release receipts. When
transforms change, rebuild in a fresh namespace and explain any identity
change before revising a reference.

The [Databricks and Snowflake runbook](docs/cloud.md) describes optional
hosted checks that have never been executed here. No provider run or
spend is authorized. Keep the [V2 and V3 roadmap](ROADMAP.md) separate.
Consult [the development agreement](AGENTS.md) before future changes.
