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

[Phase 7](docs/phase-7.md) passed PostgreSQL verification in Linux CI.
The Mac sandbox denied shared memory during initdb. Keep the temporary
server test isolated and preserve the approved publication IDs across
retries. See the [standalone commands](docs/testing.md) for new batches.

[Phase 8](docs/phase-8.md) passed in the [Linux Compose job](https://github.com/harshikbenz/MarketLake/actions/runs/50664842645/job/156335546738).
Both publication IDs matched a separate Mac Spark run. Docker is absent on
the Mac. See the [Airflow receipt](docs/results/phase-8-airflow.json) for
the stale rejection, post-commit retry, repaired interval and cleanup.
The engine job on that revision encountered a Maven 429. The subsequent
download change preserves both jar digests and adds a fallback mirror.

[Phase 9](docs/phase-9.md) measured ten independent 100,000-event
publications, a single query across their Silver snapshots, one- and
two-worker Spark execution, intentional worker loss and PostgreSQL
access paths. Keep the manifest limit, the current partition key and
the existing composite primary key. The scale results apply to a
single host. Check the workflow on the exact revision before release.

## Remaining work

1. Complete the end-to-end audit, presentation and CV evidence.
2. Keep [Databricks and Snowflake](docs/cloud.md) optional and unverified.
   No provider runs or payments are authorized. Keep V2 and V3 separate.

## Continuation

Check the working tree, latest CI, README, design, ledger, learning index
and relevant tests before each phase. Follow [hybrid development](AGENTS.md).
Record evidence, corrections and limits. Publish each lesson with its code.
