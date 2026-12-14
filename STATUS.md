# Engineering handoff

**V1 local work is verified. Full cloud verification remains open.**
Check [GitHub Actions](https://github.com/harshikbenz/MarketLake/actions)
against the current main commit. Read the [release review](docs/release.md),
[gate ledger](docs/acceptance.md), [Phase 5 report](docs/phase-5.md),
[learning index](docs/learning/README.md) and [demo](docs/recovery-demo.md).

The [local audit](docs/results/phase-5-audit.json) ties the synthetic smoke
and correction experiments to the tested package digest. The
[recovery receipt](docs/results/phase-5-recovery.json) records eight reader
observations and two audited switches. The [public evidence](docs/results/phase-4-public.json)
covers two ETHBTC trading days. Keep archive and benchmark claims within the
[measured scope](docs/performance.md).

## Remaining work for the full platform

1. Confirm authorization and bounded resources under the [cloud runbook](docs/cloud.md).
   Avoid shared namespaces. Do not request credentials in chat or commit them.
2. Run the initial and corrected publications on actual Databricks. Retain
   run IDs, manifests, job runtimes and a verified transfer receipt.
3. Execute the Snowflake stage, exact comparison and pointer protocol.
   Verify active views and counts after both injected failures and replay.
4. Record query IDs, actual usage, idle time and scoped cleanup. Update
   LH-A6, LH-A7 and LH-A9 only after their required evidence exists.
5. Add the observed cloud results to the lesson and repeat the final audit.
   V2 and V3 remain outside this release.

## Continuation protocol

Read README, this file, gates, [design](docs/architecture.md), tests, learning coverage,
latest commits and current CI. Resume the first outstanding task. Use hybrid development.
Explain major choices and mathematics. Build independently, keep substantial lessons
and interview answers with each phase, test against independent examples and update
the phase report and trackers. Resolve failed checks before marking done. Keep
synthetic data the default and sensitive material outside Git. Defer V2 and V3 per
[roadmap](ROADMAP.md). Require explicit budget and account details before cloud work.
