# Phase 5 · Prove what a reader saw

**Goal.** By the end, you should be able to recover a failed publication,
explain why the old result remains accessible and tell an interviewer what
the evidence actually establishes. Review [historical snapshots](phase_2.md)
and [warehouse publication](phase_3.md). You need Python dictionaries,
exceptions, basic SQL and the idea of a file checksum.

## 1. One correction, three distinct identities

A correction request arrives twice. Is that one new price, two new files or
two executions? Those are separate questions. The local implementation has
three identifiers that answer them.

| Name | Computed from | Changes when |
|---|---|---|
| Batch ID | Canonical manifest listing input file names, byte digests and row counts | Input packaging or bytes change |
| Run ID | A new random identifier for each attempted execution of the publisher | A failed operation starts a new attempt |
| Publication ID | A versioned description of the transform, catalog and typed Silver revision history | The logical history or the versioned definitions change |

A fourth value binds the exact publication manifest to its approval. This
SHA-256 includes the original availability time, table versions and export
hashes. Two independent roots may compute the same logical publication ID
and have different manifests. Always verify the manifest **in the root
that approved it**. A different manifest for an already active warehouse
ID is rejected. Retry with the original approved download.

## 2. Compute a stable identifier

Read [identity.py](../../src/marketlake/identity.py). We found during review
that tying the publication to the execution would give two names to the
same history after two clean builds. Now `transform_signature` binds the
catalog digest, schema definitions and relevant Python modules. Changing
even the formatting of these source files can change the signature. This
conservative design favors explicit rebuilding after a code change.

The publisher selects the recorded Delta version of Silver. It keeps the
typed logical revision columns, including exchange time, price, quantity
and operation, and drops the two delivery clocks. These clocks still
matter when reconstructing knowledge from Bronze. The current-history
identity must survive different ingestion times.

```text
encode each logical row with alphabetically ordered fields and explicit nulls
hash each encoded row with SHA-256
sort the fixed-width digests
initialize a digest with format version, transform signature and typed schema
feed the sorted binary tokens to that digest in order
keep the first 32 hexadecimal characters for the publication ID
```

Imagine two rows yielding tokens 8 and 3. Both orders become [3, 8]. Adding
a third row with token 3 would produce [3, 3, 8]. A set would lose that
multiplicity. Here Spark orders the tokens and the driver consumes them
with `toLocalIterator`. Hashing is roughly linear in encoded bytes. Sorting
n tokens adds O(n log n) comparison work and a distributed shuffle. The
iterator avoids retaining every full event on the driver during this pass.
The earlier input validation still materializes bounded batches.

A 32-character hexadecimal ID carries 128 bits. Collisions are possible.
We keep the full approval digest and check the exported bytes. No claim of
mathematical uniqueness or protection against a compromised local writer
follows from hashing.

## 3. Trace the failing withdrawal

Open the [four source events](../../fixtures/events.jsonl), the [expected
values](../../fixtures/expected.json) and the [recorded demo](../results/phase-5-recovery.json).
Run `make recovery-demo` in the [prepared environment](../recovery-demo.md).

| Step | Economic calculation | Reader |
|---|---|---|
| Initial | (10 × 100 + 20 × 101) / 30 | A at 100.66666667 |
| Same batch | Identical input digest | A at 100.66666667 |
| Correct T1 | (10 × 102 + 20 × 101) / 30 | B at 101.33333333 |
| Withdraw T2, stop during export | The candidate now contains just T1 | B at 101.33333333 |
| Retry withdrawal | 10 × 102 / 10 | C at 102.00000000 |
| Request A by ID | Read the archived files belonging to A | A at 100.66666667 |

In [pipeline.py](../../src/marketlake/pipeline.py), `publish` holds a file
lock while it checks the control state. Exact batch replays can return
early. A different file carrying the same economics reaches ingestion,
where Bronze preserves the new evidence. If the resulting logical history
is unchanged, the writer records `UNCHANGED`. Its old manifest stays
immutable. A requested backfill still checks full source replay before
clearing a hold.

For a new version, `_run` writes under `attempts/RUN/ID`. During the
withdrawal the demo raises an exception after the first Parquet export.
The exception handler appends `FAILED` and re-raises. The demo catches
only the intended error. Look for the failed attempt in the ledger, then
compare its publication ID with the one on the later `PUBLISHED` entry.
The failed attempt had a file. It never had approval.

## 4. What if a complete directory is already there?

There are two filesystem transitions. First move the completed directory
to its canonical publication path. Then atomically replace the control
record. Between them a crash can leave complete files with no approval.
The [orphan test](../../tests/publications.py) interrupts exactly there.
It asks to read the ID and expects rejection. On retry, the writer preserves
the orphan under the new attempt before installing a verified replacement.
This is why a researcher must use `read_snapshot` instead of listing folders.

The local guarantee depends on one writer, a trusted root and same-filesystem
rename. Delta commits across several tables do not form one transaction.
A successful local test also says nothing about a remote account's file
permissions or Snowflake's SQL behavior.

## 5. Restore a reader without erasing history

`switch_snapshot` in [snapshots.py](../../src/marketlake/snapshots.py)
checks the expected current ID so a stale operator cannot accidentally
replace a more recent selection. It validates the target manifest and each
file, records the reason and updates both selection and audit history in
the same control-file replacement. An interrupted or held operation must
be resolved first.

The latest approved version remains C when readers are switched to A.
Silver still contains the withdrawal. Advancing a new batch from A could
copy old values on days the batch does not touch. The publisher therefore
blocks new writes until C is restored. Read `publication_id` and
`latest_approval` together in `health`. The audit trail shares the
same local trust boundary as the approvals. An administrator who can
rewrite that directory can also rewrite its history.

Before reserving a backfill attempt, `publish` checks the pending Bronze
history for an unresolved winning revision. Replaying a disputed price
cannot tell us which number is correct. The regression test first submits
100 and 101 for the same revision, expects backfill rejection without
taking the retry slot, then submits the higher revision at 102. That new
evidence resolves the hold.

## 6. Evidence and testing

The [presentation driver](../../scripts/recovery_demo.py) checks eight
observations and compares the final bundle in two readers. The
[reproduction driver](../../scripts/reproduce.py) uses new namespaces to
check the smoke fixture and original-versus-incremental experiment.
The [audit](../../scripts/audit_release.py) cross-checks receipts against
approval records, source digests, baseline values and the public replay.

| Failure | First thing to inspect | Safe response |
|---|---|---|
| Different ID on equivalent history | Catalog, source signature, column types and revisions | Compare definitions and records before trying another run. |
| Failed attempt after export | Control record, candidate ID, last committed stage | Retry the exact manifest. Never promote by renaming a folder manually. |
| Stale expected ID | Actual active ID and latest approval | Review changes before choosing a new target. |
| Reader rejects a file | Approved manifest digest and file checksum | Preserve the damaged copy and recover from a verified archive. |
| Local gate passed but cloud gate open | Job and query receipts | Leave deployment claims open until a real authorized trial. |

## 7. Exercises and self-check

1. A vendor renames a file and sends the same bytes in a new manifest.
   Which identifiers can change? Does this add volume?
2. T2 is withdrawn. The writer crashes after the complete directory rename
   but before the control-file replacement. Which ID should readers see?
3. The latest snapshot is C and readers are temporarily on A. Why is a
   new incremental correction on another day dangerous?
4. Compare the evidence for the VWAP formula with the evidence for file
   integrity. Can a checksum detect a mistaken denominator?
5. Two runs agree on all rows. One takes longer. Which tests should pass
   and what should the performance report say?

Attempt the [solutions](solutions.md), rehearse the [discussion](../interview/portfolio.md),
then present the [demo](../recovery-demo.md) without reading the answers.
You should be able to locate the pointer switch, predict a stale rollback
failure and explain why three cloud gates remain open. Use the
[release review](../release.md) to check your claims.
