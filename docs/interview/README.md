# Phase 0 interview rehearsal

**Explain the problem in thirty seconds.** A price correction should change the
best current bar while leaving a previous research snapshot reproducible. The
reference example filters by receipt cutoff, resolves revisions and computes a
volume-weighted price. The next challenge is retaining that evidence across retries.

**Why exclude instrument from the event key?** Corrections may move instruments.
Including the symbol would create a new trade and leave the original active.
Follow-up — how do you bound collisions? Scope ID by venue and source and require
stable identifiers from each source adapter.

**Why can a hash match and still give a wrong price?** Matching file digests show
the same bytes. Both engines could have processed a wrong formula. Independent
hand totals catch a shared units or weighting mistake. Follow-up — why compare
typed values across engines? Decimal spellings and physical encodings can differ.

**What is the cost of resolving a minute?** Expected linear scan, one retained
winner per identity and a final key sort for deterministic presentation.
Follow-up — what changes in Spark? Grouping may redistribute rows between workers.
Measure shuffle bytes before proposing partition changes.

**Can you claim cloud reliability yet?** No. The example has no remote commit.
Follow-up — which crash is subtle? After a pointer update the acknowledgement
may be lost. Read the active publication and compare checksums before retrying.

## Phase 1 · Defend the ingestion path

**Is a matching file digest sufficient to deduplicate trades?** No. One trade
can occur in files with different hashes. The physical key preserves evidence,
while the revision key and canonical fingerprint distinguish equal economics
from a disagreement. Follow-up — why keep the first receipt? It defines a
collector cutoff. Pipeline availability also needs the ingestion clock.

**Why retain revision 0 after revision 1 arrives?** A historical query before
the correction needs revision 0. Follow-up — what if revision 1 is a retraction?
Keep the tombstone, rank first and only then exclude the winner from current events.

**Why can a close look plausible while the data is wrong?** A duplicated
middle trade may leave OHLC unchanged while inflating volume and biasing VWAP.
Follow-up — demonstrate the invariant. Reconcile every physical row and compare
the multiset of all Silver values before and after repeated loads.

**What would you change at scale?** The baseline buffers verified bytes and
computes fingerprints on one driver. Move parsing to partitions with stable
line positions, preserve file-level verification and compare against this
bounded reference. Measure shuffle, skew and peak memory before changing
partition layout. Follow-up — why is increasing the batch cap insufficient?
It increases peak driver memory and task serialization without distributing parsing.
