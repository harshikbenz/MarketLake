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
