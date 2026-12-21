# Phase 5 · Historical release review

For V1.0.0 see the [final audit](phase-10.md). This historical review
retains the original offline commands and provider gates. Hosted execution
is optional in the [revised scope](acceptance.md).

The local release is evaluated with real Spark and Delta, approved Parquet
snapshots, two local readers and separately verified public spot archives.
The [full platform gates](acceptance.md) remain open for actual Databricks and
Snowflake execution. A local test cannot promote a simulated account to a
verified deployment.

## How to verify locally

Use [setup](testing.md) to install the pinned environment. First populate
the two pinned Java artifacts and four public archives. The public
download command also runs one reconciliation.

```sh
export MARKETLAKE_DELTA_JARS="$(bash scripts/delta_jars.sh)"
make public-fetch
```

With the jars and archives cached, run the following in that shell.
Choose a new run directory each time.

```sh
make audit-local RUN_DIR=work/audit-01
```

This command composes the long [offline reproduction](research.md), the
[recovery demo](recovery-demo.md), a second public check using the local
cache and the [evidence verifier](../scripts/audit_release.py). Expect
several minutes and allow disk space for independent histories and logs.
Review `work/audit-01/audit.json` only after a zero exit status.
To recheck a retained run without relaunching Spark, use

```sh
PYTHONPATH=src python3 scripts/audit_release.py work/audit-01/reproduction work/audit-01/demo work/audit-01/public.json
```

The verifier checks the gate receipt, package and measurement source digests,
approved manifest and export hashes, all paired trial identities, the persisted
panel, eight observed reader states, the approval history, and the public
report. It cannot verify independent provider execution. Keep the named
namespace, raw archives, logs and credentials outside Git. The repository
retains compact results and deterministic fixtures.

## Final audit matrix

| Requirement | Implementation | Evidence | Status |
|---|---|---|---|
| LH-01 and A1 · physical provenance and validation | File digest, row number, raw payload, schema checks and exclusive disposition counts | [Ingestion suite](../tests/delta_ingestion.py), [public tests](../tests/test_public.py) | Verified locally |
| LH-02 and A2 · lakehouse and replay | Bronze, Silver revision keys, Gold tables and approved immutable snapshots | [Three deliveries](results/phase-1-replay.json), [demo](results/phase-5-recovery.json), [reproduction](results/phase-5-audit.json) | Verified locally |
| A3 · financial corrections | Deterministic OHLC, exact VWAP, separate event-weighted spreads and retractions | [Financial oracle](../tests/gold_engine.py), [fixture](../fixtures/expected.json) | Verified locally |
| A4 · point-in-time access | Receipt and ingestion filters before revision ranking, frozen exports, explicit publication selection | [Historical reads](../tests/publications.py), [panel boundary](../tests/research_sql.py) | Verified locally |
| A5 · backfill parity | Rebuild moved and emptied days, compare complete multisets and retain earlier snapshots | [Sorted, shuffled, queued and corrected cases](../tests/publications.py), [paired results](results/phase-5-measurements.json) | Verified locally |
| LH-03 · versioned serving | Spark job, transfer client, staged load, typed checks and conditional approval | [Job body on Spark](../tests/bridge_engine.py), [simulated session](../tests/test_bridge.py) | Implemented, live validation pending |
| LH-04 and A6 · local recovery | Interrupt after Bronze, after Silver and during export. Also interrupt before approval, reject stale switches and restore a historical selection | [Publication suite](../tests/publications.py), [recovery receipt](results/phase-5-recovery.json) | Four local interruption points verified |
| A6 · warehouse recovery | Simulate loss after load and after pointer switch | [Protocol tests](../tests/test_bridge.py), [live procedure](cloud.md) | Both actual warehouse checks pending |
| A7 · cross-engine equality | Compare every typed field against the approved export before serving | [Reconciliation code](../src/marketlake/bridge.py), [warehouse](../src/marketlake/warehouse.py) | Live Databricks and Snowflake comparison pending |
| LH-05 and A8 · reproducibility and evidence | Pinned dependencies, five SQL examples, 20-row as-of export, time, storage and memory measurements | [Run receipt](results/phase-5-audit.json), [raw results](results/phase-5-measurements.json), [method](performance.md) | Verified locally |
| REAL · independent public prices | Rebuild ETHBTC from daily files across a timestamp-unit change | [Checksums and 2,880 minute dispositions](results/phase-4-public.json) | Verified on two days |
| A9 · provider operations | Job and query ID capture, usage review, failure exercises, stage inventory and scoped cleanup plan | [Cloud procedure](cloud.md) | Requires live account, budget, execution and cleanup evidence |
| Educational and portfolio review | Guided reading, exercises, solutions, timed presentation and defensible claims | [Learning index](learning/README.md), [portfolio](interview/portfolio.md), [interview bank](interview/README.md) | Local material reviewed, cloud observations pending |

## What the review changed

- **Engineering.** Separated random execution IDs from stable logical
  IDs. Isolated partial candidates. Added a verified export command and
  audited historical selection. New work is blocked during a rollback.
- **Domain.** Recomputed all three fixture prices by hand and checked
  the actual reader results. Confirmed that the archive exercise treats
  29 inactive minutes separately from missing or mismatched active candles.
- **Recovery.** A regression exposed a backfill taking the retry slot while
  the winning price was disputed. The publisher now checks unresolved
  keys first. A higher revision can clear the hold. An extra crash test
  covers the gap between directory installation and approval.
- **Research.** Compared exact logical results before measuring speed.
  Kept slower partitioned-query observations and the cost of a full Silver
  scan in view. The new publication identity can change performance, so
  retain the Phase 4 benchmark under its original version.
- **Learning and review.** Ran the documented reader queries and pointer
  switches in a disposable demo copy. Linked every phase to its source,
  exercises and solutions. The interview brief identifies the limits of
  the evidence and separates future features from implemented work.
- **Reproduction.** The local run used the existing pinned environment
  and clean data roots. The [workflow](../.github/workflows/ci.yml)
  installs dependencies afresh on Linux and compares the 100,000-event
  output with the logical baseline. CI uses generated fixtures. Public data
  was independently replayed from the verified cache outside CI.

## Remaining scope

The core supports a trusted POSIX root, one cooperating writer and bounded
batches. Recovery uses injected exceptions. A power failure, distributed
locking, performance on millions of events and live exchange receipt times
are outside these results. The physical ingestion path and logical ID pass
still have driver-side costs. Older approved IDs remain readable. Keep
their original manifests and start a fresh writable root for the new format.

A full release needs the [live trial](cloud.md), including explicit scope,
a user-selected spend cap, isolated storage, actual run/query identifiers,
matching rows, provider-side retries, measured usage and a cleanup receipt.
No paid resource is launched by the local commands. The [roadmap](../ROADMAP.md)
keeps V2 feature serving and V3 streaming separate.
