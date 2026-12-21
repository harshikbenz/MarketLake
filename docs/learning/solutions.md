# Phase 0 solutions

1. At 10:01:09 T1 still costs 100, so VWAP is 3020/30. At 10:01:10 it costs
   102 and VWAP is 3040/30. Both have 30 units because the correction only changes price.
2. Inside the test class, reuse T2's tombstone shape with T1's identity and original
   event fields. Revision 2 supersedes T1.1. No current upserts remain.

   ```python
   cutoff = END + 10_000_000_000
   last = dict(CORRECTION, operation="RETRACT", revision=2, received_ts_ns=cutoff,
               trade_price=None, trade_qty=None)
   self.assertIsNone(totals(resolve([*ROWS, last], cutoff)))
   ```

3. Rebuild 10:00 from remaining trades and 10:02 with T1. Updating only 10:02
   double counts T1. After T2's retraction remove the 10:00 bar. Both minutes
   affect the same UTC day. Recheck its open, close, active minutes and sums.
4. A collector may have a message that the pipeline has yet to make available.
   Pin an actual publication and preserve both timestamps, transformation version
   and input history. A downloaded archive cannot prove historical arrival.

## Phase 1 solutions

1. An unchanged file with a different basename has a different manifest ID.
   The file digest remains identical. The new batch owns zero physical rows
   and reports the original line count as reused. The original Bronze path
   remains intact. An exact manifest retry returns the original accounting.
2. One invalid among 1,000 is exactly 1,000 parts per million and passes.
   With 999 total, 1,000,000 exceeds 999 × 1,000. The strict upper limit is
   crossed. This comparison uses integer arithmetic.
3. All three become conflicts. Classifying the final 100 as an ordinary
   duplicate would conceal the dispute. Collect variants before deciding.
4. Deliver revision 2 first and revision 1 a week later with an earlier event
   time. Check that both revisions exist, the delay flag is set and the
   current winner remains revision 2. After an interrupted Bronze write,
   resubmit the same manifest. The physical coverage check prevents a second
   append and the downstream merges finish the job. Phase 2 must verify it
   with explicit crash injection and an operational ledger.

[Return to Phase 1](phase_1.md)

## Phase 2 solutions

1. Add 495 to 4,120 and 5 to 40. The new ratio is 4,615 / 45 =
   102.55555556. Both the low and the close are 99. The open remains 100.
2. The stable revision key finds both I1 and I2. Removing the entire UTC day
   first discards the old I1 row. Reaggregating the newest events adds I2.
   Other instruments on that day are recomputed as well.
3. The sequences [A, A, B] and [A, B] have equal sets. EXCEPT ALL from the first
   to the second yields one A. Reverse comparison is required for missing rows.
4. DISCOVERED, BRONZE_DONE, SILVER_DONE and GOLD_DONE precede FAILED. The previous
   publication stays active. Retry the identical manifest. The next phase also
   needs recovery after a warehouse load and after losing the acknowledgement
   of a successful pointer switch.

[Return to the Gold lesson](phase_2.md)

## Phase 3 solutions

1. Volume stays 30. Notional remains 10 × 102 + 20 × 100 = 3,020 and
   VWAP stays 100.66666667. Trade count and low are unchanged. Open rises
   to 102, high rises to 102 and close falls to 100. Row comparison catches it.
2. The file's name alone cannot establish its contents. Reload into a fresh
   table, check COPY counts and errors and compare the staged values against
   the verified export before inserting anything.
3. The retry makes zero new inserts. The first successful transaction issued
   three table inserts. A matching ID with a different manifest hash is a
   conflict. The client stops before modifying stored rows.
4. Read A from the control row once. Use that ID for both versioned queries
   under a role allowed to read historical data. The current views can change
   independently between the two statements.

[Return to the warehouse lesson](phase_3.md)

## Phase 4 solutions

1. The day is still open at midnight minus one nanosecond. At midnight both
   day closure and publication availability have been satisfied. The earlier
   day can enter the panel at equality.
2. Overlap is {3, 8}. Only minute 2 has trades without quotes. The union
   contains five minutes, leaving 1,435 silent minutes.
3. The row is classified as changed. Both high values appear inside the
   tuple compared by `IS DISTINCT FROM`. The abbreviated diff prints equal
   VWAP and volume in this example. Query the two pinned minutes to inspect
   the individual prices.
4. The amount increases by 15 × (123.45 − 100.63) = 342.30. Divide
   3,115.37 + 342.30 by 31 to obtain 111.53774194.
5. File discovery and reading extra metadata can cost more than the saved
   scan. Build two layouts from one 30-day source, hold compression, thread
   count and SQL fixed, verify exact parity, then alternate repeated one-day
   and whole-month queries. Record file sizes, plans and first and warm
   latencies separately.

[Return to the Phase 4 lesson](phase_4.md)

## Phase 5 solutions

1. A new manifest name for an entry can change the batch ID. A new
   execution receives a new run ID. The same file digest and line numbers
   contribute no extra physical rows. Silver history, publication ID and
   volume stay unchanged.
2. Readers still see B, the corrected version before T2 was withdrawn.
   The directory itself grants no approval. The next attempt preserves
   that orphan and validates the new candidate before switching to C.
3. Unaffected day slices would come from A while Silver already contains
   C's changes. Restore C before publishing new changes.
4. A trusted checksum detects unexpected bytes. The same implementation
   can consistently write the wrong number and still produce valid hashes.
   Hand totals and an independent calculation check the arithmetic.
5. Correctness and reproducibility of the financial result should pass.
   Keep the slower sample, record the workload and timing boundaries and
   report the range and median, including any missed performance target.

[Return to the final lesson](phase_5.md)

## Phase 6 · Standalone Spark

1. Registration reserves capacity. A one-partition job or delayed executor
   startup can leave a worker idle. Inspect completed tasks by job group.
2. (10 × 102 + 20 × 101) / 30 = 3,040 / 30 = 101.33333333. Keep both
   sums separate until the final division.
3. The publication check fails. A task from a different stage group gives
   no evidence of participation in publishing the snapshot.
4. Amdahl's ideal bound is 1 / (0.25 + 0.75 / 2) = 1.6. This assumes
   perfect parallel work division and ignores extra coordination.
5. Loopback addresses refer to different machines. The source checkout,
   virtual environment, Delta jars and file paths are no longer shared.
   Distribute the dependencies, use reachable protected addresses and
   shared storage with an appropriate commit protocol. Test recovery again.

## Phase 7 · PostgreSQL

1. An older minute would conflict with its corrected replacement. Overwriting
   it would erase a valid historical result.
2. A writer can see its own uncommitted rows. A separate reader checks
   externally visible state after each attempt.
3. The expected parent is B. Publish B, reconcile it and then submit C.
4. At 10:06 the prior minute is missing. Returns at 10:07 through 10:11
   supply the first complete window, subject to publication availability.
5. Midnight loses the previous day's final close. Compute the window with
   enough prior rows, then restrict the output dates.

## Phase 8 · Airflow

1. A lag of precisely 300 seconds passes. One nanosecond more fails.
2. The system replays a historical session. Compare feed coverage to that
   session's close and measure operational publication age separately.
3. Read the original ID from XCom. Revalidate the bytes and refuse a mismatch.
4. The database committed before the first task raised. The retry sees its
   own publication ID, compares the approved metadata and reads back the
   existing rows. It has no need to insert more rows.
5. No. The maximum tracks a whole feed. Per-instrument checks need expected
   symbols, calendar rules and an explicit treatment of inactive markets.

## Phase 9

1. Divide baseline time by new time. 2 / 0.05 = 40× for the query.
   A pipeline that also spends 998 ms elsewhere drops from 1,000 ms to
   998.05 ms, about 1.002× overall. Index maintenance may add more cost.
2. A single key can now appear in several partitions. Sum the partial
   counts, quantities and amounts again by label and minute. Compute a
   ratio only after combining the amounts and quantities when the key
   represents a meaningful price series.
3. Mean 10, maximum 60, ratio 6. Excluding five empty partitions gives
   a mean of about 26.67 and a misleading ratio of 2.25.
4. The database could commit and lose the acknowledgement. The second
   attempt might insert again. Use a stable publication key, enforce
   uniqueness and reconcile before an atomic pointer switch.
5. Reject it. First check the pinned snapshot IDs, then compare missing
   and changed keys and values. Check revision visibility, minute
   boundaries, rounding and join coverage before measuring again.

## Phase 10

1. Volume and bar count remain unchanged. Notional rises to 3,041 and
   VWAP becomes 101.36666667. Exact row checks and the digest over the
   same canonical fields detect the error.
2. A retry receives a new attempt ID. A replay of identical bytes retains
   its batch ID. Re-encoding can change the batch ID. The logical ID
   remains stable if the revision history and transform inputs are unchanged.
3. No. The stale-input branch must stop before publication and record a
   visible reason. A final count cannot prove how the result was reached.
4. At the later of bar end and publication availability, here two minutes
   after close. A downstream consumer must also respect its own delivery lag.
5. The inputs are cached and synthetic. The timer covers a batch action,
   including result transfer, with no exchange network or live queue.
   Repeated trials help characterize that action on that host.

## Phase 11

1. Use numeric ID 9 first. OHLC is 9, 12, 9, 12. Volume is 3, notional is
   9 + 24 = 33, and VWAP is 11. The Spark fixture deliberately reverses input order.
2. The arithmetic mean is 15.5. The two minutes together have 53 of notional
   and 4 units, so VWAP is 13.25. Weight each price by executed quantity.
3. The two-day lag makes January 4 eligible. January 2 succeeded. The cursor
   remains on January 3, so retry January 3 then January 4.
4. Archive event time cannot tell when a researcher observed a trade. Record
   receipt time, ingestion time and revisions as in the core V1 pipeline.
