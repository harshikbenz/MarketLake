# Phase 5 report · Release and recovery

## 1. Objective

Give a reproducible demonstration of a correction, an interrupted withdrawal,
recovery and historical reads. Audit the release against the V1 specification
and prepare a defensible interview walkthrough and portfolio.

## 2. Functionality delivered

The local pipeline separates execution attempts from logical publications,
reuses an unchanged approval, isolates partial exports, handles a crash just
before approval and supports audited rollback and restoration. New CLI commands
copy and reconcile verified exports. The presentation driver runs the full
correction example. The release audit links reproducibility, demo and public
records to their supporting files.

## 3. Files and responsibilities

| Files | Responsibility | Change |
|---|---|---|
| [Identity](../src/marketlake/identity.py), [publisher](../src/marketlake/pipeline.py) | Logical ID and orchestration | Hash the pinned Silver history, isolate attempts and protect pending corrections |
| [Snapshots](../src/marketlake/snapshots.py), [CLI](../src/marketlake/cli.py), [bridge](../src/marketlake/bridge.py) | Reader access and recovery | Add audited selection, verified copy and a shared typed comparison |
| [Workspace job](../jobs/databricks/smoke.py), [warehouse CLI](../scripts/cloud_smoke.py) | Adapter consistency | Use the shared identity and local reader comparison, with live checks still open |
| [Demo](../scripts/recovery_demo.py), [audit](../scripts/audit_release.py), [measurements](../scripts/measure.py) | Verification | Record reader observations, validate retained evidence and compare stable IDs across six trials |
| [Publication tests](../tests/publications.py), [Makefile](../Makefile), [workflow](../.github/workflows/ci.yml) | Regression coverage | Exercise interruptions, conflicted history, no-op deliveries and rollback safeguards |
| [Learning path](learning/README.md), [portfolio](interview/portfolio.md), [audit table](release.md) | Educational and release evidence | Add a lesson, exercises, presentation and review. Update the handoff and acceptance ledger |

## 4. Concepts

Logical versus physical identity, content digests, idempotency, local
filesystem visibility, optimistic pointer checks, incremental correctness,
the cost of global sorting and the distinction between a simulated failure
and a real warehouse interruption.

## 5. Design decisions

Use a hash of the full logical revision history and versioned definitions
for a stable publication name. A new revision remains distinct even if a
rounded bar is unchanged. Keep a full manifest digest per root to verify
exact provenance. This adds a history scan and a global sort. Keep one
writer and freeze new publication while an older version is temporarily
active. This avoids mixing stale carried rows with newer Silver values.

## 6. Implementation walkthrough

The demo submits three source batches plus a repeated delivery. On the third
batch it injects a failure after the minute export. The current reader still
sees the corrected publication. The successful retry uses a fresh attempt
and the same candidate identity. A pinned query retrieves the first price.
Rollback and restoration exercise the operator controls. The final export
is copied and checked with both local readers.

## 7. Run commands

From a [prepared checkout](testing.md), use fresh directory names.

```sh
export MARKETLAKE_DELTA_JARS="$(bash scripts/delta_jars.sh)"
make recovery-demo RUN_DIR=work/phase5-talk
make public-fetch
make audit-local RUN_DIR=work/phase5-audit
```

The first setup and download need network access. The audit uses cached
jars and archives. The recorded audit was run by invoking its component
commands individually, then cross-checking the outputs. The full demonstration
and reader commands are in the [presentation notes](recovery-demo.md).

## 8. Example

| Observation | Volume | Notional | VWAP |
|---|---:|---:|---:|
| Original and duplicate delivery | 30 | 3,020 | 100.66666667 |
| Corrected T1 | 30 | 3,040 | 101.33333333 |
| Failed withdrawal export | 30 | 3,040 | 101.33333333 |
| Recovered T2 withdrawal | 10 | 1,020 | 102.00000000 |
| Rollback to initial | 30 | 3,020 | 100.66666667 |
| Restore latest | 10 | 1,020 | 102.00000000 |

[Eight reader observations](results/phase-5-recovery.json) show three approvals
and four Bronze rows. The presentation includes a separate pinned read.

## 9. Tests

| Check | Expected | Observed | Result |
|---|---|---|---|
| Standard library tests, Ruff, strict mypy | No regression | 30 offline tests, clean checks | Pass |
| Spark and Delta | Existing probe, ingestion and financial examples match | Runtime probe, five ingestion and three financial tests | Pass |
| Publication suite | No orphan visibility, no stale rollback, conflict can clear | Five publication tests including interrupted exports and unchanged replay | Pass |
| Local workspace job and SQL | Corrected VWAP and exact as-of boundaries | One job-body and four SQL tests | Pass |
| Full versus incremental | Six equivalent histories, one logical ID | Exact multiset and identity matches | Pass |
| Release evidence | Reject stale or incomplete results | Previous source version rejected, fresh receipt verified | Pass |
| Public replay | Same data and minute classification | Exact match with both previously pinned archive days | Pass |
| Live deployment | Job IDs, reconciliation, recovery, costs and cleanup | No provider run | Pending |

## 10. Acceptance

The [audit table](release.md) maps LH-01 through LH-05 and the nine original
acceptance gates to their evidence. [Fresh results](results/phase-5-audit.json)
cover local gates. The cloud half of LH-A6, LH-A7 and LH-A9 remains open.

## 11. Bugs and fixes

The old writer used a random publication ID, which prevented identical
rebuilds from sharing an identity. An interrupted attempt can now leave
files under its own path without changing the approval. A new regression
initially expected a fault without passing its injection parameter. After
correcting the test it verified the actual pre-approval crash.

The stricter retry guard exposed another edge case. If the writer reserved
a backfill operation during a pricing dispute, the resolving revision could
no longer enter the pipeline. A targeted reproduction demonstrated the
failure. A pending conflict now rejects backfill before the writer records
a running operation. The next revision resolves the example to 102.

PySpark emitted socket resource warnings. Local process inspection and
some PyArrow CPU probes were restricted on the Mac. These checks completed.
Report driver RSS separately from sampled Linux process-tree RSS.

## 12. Learning

Read [Phase 5](learning/phase_5.md), attempt the five exercises, review the
[answers](learning/solutions.md), then present the [interview brief](interview/portfolio.md).
The demo output was checked against the original hand calculations, and the
published command sequence was exercised on an isolated copy.

## 13. Limits

One writer, bounded input files, local injected failures and two selected
public archive dates. The cloud job and SQL require actual account tests.
No five-million-event, fault-tolerant cluster or production latency claim.

## 14. GitHub

[Phase history](https://github.com/harshikbenz/MarketLake/commits/main/docs/phase-5.md)
identifies the pushed revision. Inspect [Actions](https://github.com/harshikbenz/MarketLake/actions)
on that SHA for hosted verification. The measurement metadata records the
base revision before commit and the tested source fingerprints.

## 15. Remaining work

Use the [cloud procedure](cloud.md) only with the approved accounts, scoped
resources, runtime bounds and budget. Review the real provider results and
update the release evidence before claiming full platform completion.
