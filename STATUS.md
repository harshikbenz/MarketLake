# Engineering handoff

**Revised V1 is in progress.** The [original release](docs/release.md) is
the Phase 5 baseline. The approved core costs ₹0 and requires no hosted
accounts. See [roadmap](ROADMAP.md), [gates](docs/acceptance.md),
[lessons](docs/learning/README.md) and [Actions](https://github.com/harshikbenz/MarketLake/actions).

## Latest verified work

[Phase 6](docs/phase-6.md) reproduced the same 100,000-event publication
on one and two Spark standalone workers. Both executors did publication work.
The test shares a single host and filesystem. Keep the 100,000-event batch
cap until the scale study measures memory and spill. The [prior audit](docs/results/phase-5-audit.json)
and [public comparison](docs/results/phase-4-public.json) describe separate runs.

## Remaining work

1. [Phase 7](docs/phase-7.md) implements SQL publication, recovery and financial windows. Check its PostgreSQL step on the latest commit. The Mac sandbox denied shared memory during initdb.
2. Orchestrate the local pipeline and database with Airflow and containers.
3. Measure scaling, skew, worker failure and query plans. Complete the new
   end-to-end audit, presentation and CV evidence.
4. Keep [Databricks and Snowflake](docs/cloud.md) optional and unverified.
   No provider runs or payments are authorized. Keep V2 and V3 separate.

## Continuation

Check the working tree, latest CI, README, design, ledger, learning index
and relevant tests before each phase. Follow [hybrid development](AGENTS.md).
Record evidence, corrections and limits. Publish each lesson with its code.
