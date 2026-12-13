# Phase 1 contract

This increment ends at validated history. It runs as one bounded local writer.
The same folder must never have concurrent writers. The source of truth for a
delivery is an ordered UTF-8 manifest listing local JSONL basenames, SHA-256
digests and physical line counts. Version 1 covers the manifest and the event
envelope. No external paths, symlinks or repeated file digests within a manifest.
A blank line is a physical record. A trailing LF terminates its line without an
extra row. Reject a bad manifest before any Delta write. Process exactly the
bytes verified. A digest detects accidental corruption under a trusted manifest.
It does not authenticate the provider.

Hash compact key-sorted JSON of the manifest, preserving array order. Files
are immutable. A renamed file with unchanged bytes is the same physical input
even though its new manifest has a different ID. Count that file as already
seen. Preserve the original Bronze path and ingestion time. Resubmitting the
identical manifest returns its original row counts.

For each valid (source, venue, event_id, revision), compare canonical economics,
normalizing price scale and ignoring receipt time. Under the single-writer rule:

* Different payloads within the incoming group or against history quarantine
  every new row for that revision. Never elect a winner by arrival time.
* Otherwise accept its first physical row in manifest order if unseen. All
  other deliveries are duplicates. Keep the minimum receipt timestamp in
  Silver, even when an earlier timestamp is discovered later.
* Retain all accepted revisions, including lower revisions and tombstones.
  An earlier acceptance remains in history after a subsequent conflict.
  Block current use if the highest revision is disputed. A higher uncontested
  revision clears that block. Preserve quarantined evidence.
* Balance physical = invalid + conflict + duplicate + accepted. Count delays,
  negative skew and retractions separately among structurally valid deliveries.
  Above 1000 invalid rows per million by default, block the batch. A delay
  over five minutes is late. Over seven days, flag for Phase 2 backfill.
  A status here is diagnostic only. No serving pointer exists in this phase.

The CLI ingests at most 100,000 physical records in a bounded input batch.
Larger runs should deliver multiple manifests. Each verified file is held
in driver memory for this baseline. Large-scale distributed source reading and
restart orchestration are separate engineering concerns.

## Inspect the output

| Table | Key | Contents |
|---|---|---|
| bronze | file_sha, row_num | Raw bytes excluding the LF separator, basename, batch ID, nanosecond ingestion, typed fields, outcome and delay |
| quarantine | file_sha, row_num | Bronze subset with a non-null validation or conflict reason |
| silver | source, venue, event_id, revision | Accepted economic fields and independent first_received_ts_ns and first_ingested_at_ns |
| dq_batch | batch_id, invalid_limit_ppm | Immutable counts, reused rows, invalid rate decision and delay annotations |

Quality applies the limit to both newly owned physical rows and the entire
manifest, so renaming an invalid file cannot bypass the threshold. Live conflict
counts are recalculated for the CLI receipt, separate from historical batch
counts. An older disputed revision stays quarantined on redelivery even when
a higher revision has resolved the current identity. A fresh submission of
the same manifest can therefore report a different live conflict count.

inspect does no history lookup. current reads Silver and enforces unresolved
conflicts globally. It does not filter an invalid-rate batch or queued old
records. No view here is an approved publication. Never use it as one.
Keep originals with their manifest. Retry the same manifest before the next
batch following a failed write. Multiple tables have separate commit boundaries.
