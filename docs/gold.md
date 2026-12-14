# Phase 2 contract · Local publication

A publication is the unit of research access. Use a fresh managed root for this
workflow. The earlier standalone ingest command remains a staging experiment.
One local writer owns the root. Readers pin one publication ID and open exactly
the files listed there. Only the final atomic control-file replacement changes
which snapshot is visible. No warehouse, cloud transaction or live SLA is implied.

## Independently calculated examples

| Inputs | Expected outcome |
|---|---|
| Same timestamp, 10 at 100 then 20 at 101 by sequence, delivered backwards | Open 100, close 101, volume 30, notional 3020, VWAP 100.66666667 |
| Next active minute after a gap, 10 at 110 | No synthetic gap row. Daily high 110, low 100, close 110, volume 40, notional 4120, VWAP 103, two active minutes |
| Locked quote followed by spreads 0.02 and 0.04 | Count three, min zero, max 0.04, event-weighted mean 0.02 |
| T1 moves to another UTC day, then is retracted | Rebuild both UTC days. The old bucket and eventually the new bucket disappear if no other trades remain. Previously pinned files remain byte-identical. |

Rank by revision **after** receipt and optional ingestion filtering. Evaluate
tombstones only after ranking. A winning conflict is an error. Compute minute and
daily prices directly from resolved trades. Sort by event nanoseconds, source
sequence, event ID and source. Aggregate with decimal multiplication and checked
sums. Round only the final ratio to eight decimal places, half to even.

## Run and inspect locally

After [environment setup](testing.md), run from the repository root.

```sh
make generate publish
make snapshot health
make gold-test
```

The first command creates a verified input, then publishes it into work/research.
The Phase 1 run command writes a separate staging lake at work/lake. Never point
a staging command at managed tables. In the following commands --lake names
the managed root. Keep it on one local POSIX filesystem.

```sh
PYTHONPATH=src python -m marketlake.cli publish --lake work/research --manifest work/input/manifest.json
PYTHONPATH=src python -m marketlake.cli backfill --lake work/research --from 2025-01-01 --to 2025-01-02
PYTHONPATH=src python -m marketlake.cli snapshot --lake work/research --publication current
```

Use the publication_id printed by the first command in place of current to
pin the result. snapshot verifies the approved manifest and all three Parquet
digests. Each publication folder contains independent Delta tables at version
zero and their named exports. The manifest also pins the shared upstream
Delta versions. Lineage lists touched days, parent, input batches and reason.
The ledger logs run ID, operation, attempts, times and observed table versions.
Keep the catalog, control file, manifests, source bytes, ledger and published
directories together. Do not vacuum an input archive or edit a snapshot.

The three local commands exercise the pipeline without external accounts.
For a small example use the JSONL fixtures via write_batch as shown in the
[tests](../tests/publications.py). The default synthetic dimension covers I1
through I10. Its symbol change is fabricated for the lesson.

## Quality and recovery

* Single writer. The CLI acquires a nonblocking POSIX lock during publication.
  A snapshot reader pins one approved ID. A failed candidate has no such ID.
* An invalid-rate failure stops publication. Preserve the affected evidence,
  correct upstream inputs and rebuild into a fresh managed root. A disputed
  winning revision holds the batch until a higher revision arrives.
* A delay beyond seven days holds publication of the **entire** new batch and
  subsequent batches. History remains available for investigation. Exit code
  2 indicates a hold. health reports the queue size, oldest age and freshness.
  Run backfill with inclusive UTC dates covering every old and new day affected
  by pending records. An undersized request fails explicitly. A verified
  rebuild clears the queue. This conservative choice trades freshness for
  simple correctness in the single-writer baseline.
* On failure inspect the active ID, health, and ledger.jsonl. For an interrupted
  ingestion resubmit its exact manifest. For a failed backfill correct the range
  and retry. An unresolved conflict requires a higher revision first. Backfill
  rejects the request before reserving the writer for retry. Input hashes and persisted key coverage are checked again before
  merging. Reruns replay safe stages and abandon incomplete candidate directories.
  Ledger rows are evidence, never the sole reason to skip computation.
* The incremental path recomputes changed UTC days and copies unrelated rows
  from the approved parent. Export cost still scales with total output size.
  Backfill reconstructs a fresh lake from archived manifests and compares every
  non-publication column and its multiplicity with the candidate. Sorted and
  shuffled test cases use different roots. The new publication identity also
  checks that equivalent logical histories yield the same ID. Execution
  times and random run IDs stay outside the financial comparison.

## Event compatibility

| Wire format | Reader action | Verification |
|---|---|---|
| 1.0 | Exact base fields and original units | Existing v1 contract |
| 1.1 | schema_version 1 plus schema_minor 1 permits optional nullable text provider_note. Preserve raw annotation and exclude it from economic equality | First two schema-change rows share a fingerprint |
| 2.0 example | Quarantine by default. An explicit offline migrate_v2 call maps provider_event_id to event_id before v1 validation | Third fixture migrates to the original event |
| Other keys, changed units or unknown versions | Reject undeclared fields and invalid type or range. Unit changes require a new adapter | Negative tests |

The [three wire examples](../fixtures/schema_change.jsonl) document the boundary.
A supplier silently changing economic units **inside** valid numeric ranges
cannot be discovered by type checking alone. Never enable automatic Delta
schema merging for such a change.

## Operations after Phase 5

Use a new root for the deterministic ID scheme. Previous approved snapshots
remain readable by their recorded IDs. Preserve their archives. Do not
combine old and new publisher versions in one writable namespace. An existing
versioned root refuses writes under a changed transform signature.

The local CLI now supports verified export, comparison and an audited
reader switch. The [walkthrough](recovery-demo.md) gives copyable commands.
A reader switch requires a reason, an approved explicit target and the
expected active ID. It refuses a stale observation, pending work, a damaged
target or an unchanged selection. Control history records both rollback
and restoration. The temporary selection affects readers only.
