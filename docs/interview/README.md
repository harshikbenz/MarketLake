# MarketLake interview preparation

Start with the [portfolio brief](portfolio.md) for the CV bullets, three spoken
walkthroughs, code reading map, design decisions and future work. The questions
below build from Python and financial calculations to recovery and research
methods. Try each follow-up before checking the next section.

## Phase 0 interview rehearsal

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

## Phase 2 · Explain a corrected research result

**What determines an open when trades share a timestamp?** The ordered tuple
of event nanoseconds, sequence, event ID and source. Follow-up — why avoid
arrival order? It changes under replay, while those source attributes remain stable.

**Does Delta time travel solve look-ahead bias?** A storage version fixes a set
of writes. A collector cutoff selects receipts that were available to a market
observer. For actual research publication, pin the approved snapshot. Follow-up
— what happens after retention expires? Preserve immutable exports and source archives.

**Why not recompute only the replacement minute?** A move can change two
instruments and days. A retraction can leave no output row. Follow-up — where
does this implementation still pay a full cost? It scans the history and copies
unaffected rows into each complete export.

**What have you demonstrated about crash recovery?** Three injected local
exceptions leave no partial candidate visible. The retry reuses committed
input keys and verifies the newly exported result. Follow-up — can an external
warehouse join this local transaction? No. A staged candidate and a conditional
warehouse pointer update are a separate verification problem.

## Phase 3 · Data warehouse publication

**How would you validate a transfer across engines?** Agree on key grain,
decimal scale and column order. Check file hashes and counts, reject duplicate
keys and compare the sorted typed rows. Follow-up — what did the local
comparison establish? DuckDB and PyArrow agreed on 57,620 synthetic rows.
The Snowflake conversion still needs its own trial.

**Why split staging and serving?** A reader should see a complete version
while files arrive separately. Temporary tables allow the publisher to inspect
the candidate. One conditional update exposes all three committed tables.
Follow-up — would this cover a warehouse timeout? The client can read back
the active ID and manifest hash, then compare rows before deciding to retry.

**What is the role of the parent ID?** It prevents a stale candidate from
replacing a more recent approval. Follow-up — does that solve concurrent
initialization? Two initializers could attempt to create the control row.
We use one writer and fail if the control query returns anything except one row.

## Phase 4 · Research SQL and measurement

**How do you prevent a later correction leaking into an old panel?** Pin the
approved publication, compare its availability to the decision time and
require closed UTC days. Follow-up — do archive timestamps prove availability?
They record market events. A live receipt clock requires independent evidence.

**Why would Binance have a candle where MarketLake has no bar?** We found
29 minutes with zero volume and trades, flat prices and a carried close.
MarketLake groups observed trades. Follow-up — what if the candle showed
one trade? Report a missing active bar and inspect the archive and UTC key.

**What did the incremental measurement compare?** A single revision against
an existing 99,999-event history versus a clean publication containing all
100,000 records. We compared all 3 tables exactly. Follow-up — how would
you challenge the result? Increase history length, vary how many days change,
measure the total process tree, and separate warm and initial runs.

**Why keep a single file after demonstrating pruning?** At 28,800 rows,
the day-partitioned scan skipped a file but took longer in the first trial
series. Follow-up — how confident is that conclusion? It describes a small
local experiment. Repeat at the proposed deployment scale before choosing
a production layout.

## Phase 5 · Recovery and release review

**How does the implementation distinguish delivery, execution and history?**
A batch identifies a source manifest. A run identifies an attempt. A publication
identifies the typed revision history and transform definitions. Follow-up —
why retain the manifest hash too? Publication identity excludes execution
metadata. The approval digest pins the precise export that readers used.

**Why sort hashes instead of using a set?** The order of Spark partitions is
unstable. Sorting fixed-width tokens yields a reproducible sequence while
preserving multiplicity. Follow-up — what does that cost? It requires a history
scan and a shuffle. Large histories warrant partition digests and an explicit
migration strategy.

**What does a context manager contribute to reliability?** The lock handle
is closed even when a Python exception propagates. The protected section
serializes cooperating local writers. Follow-up — does closing a file commit
all Delta tables? Each table still has its own transaction. The approval
record determines which complete snapshot readers can use.

**Can a complete export be unsafe to serve?** An interruption can leave
complete files before the active pointer is changed. The orphan test verifies
that a known directory name is insufficient for a successful read. Follow-up —
how do you recover? Replay the verified input. Preserve the orphan, validate the
new files and publish through the control record.

**What would you show to a skeptical reviewer?** Start with the [audit matrix](../release.md).
Compare the demo receipt with the hand-calculated prices and the recorded
attempt IDs. Follow-up — what remains outside the evidence? Cross-provider
loading, actual remote failures, cost and cleanup all require live runs.
