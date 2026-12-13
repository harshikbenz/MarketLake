# Phase 2 · Would you trust yesterday's bar?

A desk researcher asks why a historical close changed after a download.
You need to reproduce the old number, explain the revision that changed it,
and demonstrate that the corrected number is safe to publish. This lesson uses
real code in the local pipeline. The inputs are synthetic.

**Before starting**, review [the original two trades](phase_0.md), then
[how deliveries become revisions](phase_1.md). You need multiplication,
a weighted mean, Python functions and a basic understanding of a table.
Keep the [publication tests](../../tests/publications.py) open as you read.
The objective is to predict what a reader sees at every failure boundary.

## 1. Build a financial answer by hand

An OHLC bar records the first, largest, smallest and last executed prices in
an interval. Volume is the number of units traded and notional is the total
price paid across those units. A quote, even one with a large size, contributes
no executed volume. A time bucket is a half-open interval. Exactly 10:01:00
belongs to 10:01. A missing minute has no row.

In [test_financial_oracle](../../tests/gold_engine.py), the second trade
appears first in the file. Both trades have the same timestamp.

| UTC time | Sequence | Quantity | Price | Contribution |
|---|---:|---:|---:|---:|
| 10:00:10 | 1 | 10 | 100 | 1,000 |
| 10:00:10 | 2 | 20 | 101 | 2,020 |
| 10:02:10 | 1 | 10 | 110 | 1,100 |

The first minute opens at 100 and closes at 101. There is no 10:01 bar.
The day opens at 100, reaches 110 and closes at 110. Two active minutes
out of 1,440 indicate sparse activity in this fixture. A lack of trades alone
cannot tell you whether the exchange was quiet or a file was lost.

$$V=\sum_i q_i=40,\quad N=\sum_i p_iq_i=4120,\quad VWAP=N/V=103.$$

Try averaging the two minute VWAPs. You get approximately 105.33333333.
That implicitly gives ten units the same weight as thirty. Summing notionals
and volumes first gives the correct weights. Daily bars in Spark use the raw
resolved trades. DuckDB independently rolls up the minute outputs for an
additional test. A fourth trade exactly at the next midnight starts a new day.

Quotes have their own key. A bid of 100 and asks of 100, 100.02 and 100.04
give three spreads of 0, 0.02 and 0.04. Their event-weighted mean is 0.02.
If the first quote lasted 58 seconds and each of the other two lasted one,
the time-weighted mean would instead be 0.001. The duration of a quote is
not present in an event mean. That is why the column name spells out its weighting.

## 2. Read the Spark expressions like SQL

Start in [gold.py](../../src/marketlake/gold.py). aggregate receives a DataFrame
of winning upserts and an optional list of whole UTC days. It returns three
lazy DataFrames. A Spark action such as a write triggers computation.

```python
order = f.struct("event_ts_ns", "source_seq", "event_id", "source")
weighted = f.udf(ratio, "decimal(18,8)")
```

A struct is a composite value. Spark compares these fields from left to right.
Timestamp decides first. Sequence breaks a tie. Event ID and source finish
the ordering. The resolved identity makes that ordering unambiguous within
a venue and instrument. min_by selects the price attached to the smallest
ordering value. min(price) selects the lowest price regardless of time.
Using first after a shuffle could tie the result to a particular execution plan.

The nested bars function closes over the trade DataFrame and the order expression.
For minute output it groups by venue, instrument, day and minute. For daily
output it omits the minute key and counts distinct minutes. GROUP BY reduces
multiple rows to one. A window such as the revision ranking below retains rows
until a separate filter removes them.

The quotient is computed **once per group** with Decimal. Decimal(18,8) has
ten whole digits and eight fractional digits. A signed 64-bit quantity needs
up to nineteen decimal digits. The explicit quantity cast lets Spark retain
the product scale. ANSI arithmetic rejects overflow. ratio uses a local decimal
context with room for the numerator and denominator, then rounds once to eight
places, ties to even. For example 1.000000005 becomes 1.00000000. A Python
user-defined function adds a JVM-to-Python transfer. Its cost is paid on groups.
Before replacing it with faster native division, test midpoint and maximum values.

## 3. Choose the correct past

Imagine the collector received T1.0 at 10:00:11 and T1.1 at 10:01:10.
A 10:01:09 query must return T1.0. Ranking the entire history first would
discard T1.0, then filtering out the later winner would erase T1 altogether.

```text
select actual deliveries known by the receipt and optional ingestion cutoffs
find the maximum visible revision per identity
reject distinct economic fingerprints at that winning revision
choose one representative delivery and suppress winning retractions
```

[as_known_at](../../src/marketlake/gold.py) uses Bronze because it preserves
**pairs** of clocks. Suppose two identical messages have (receipt, ingestion)
values (10, 30) and (15, 20). At cutoffs (12, 25) neither observation qualifies.
Independent minima (10, 20) would invent a message nobody saw. The receipt
query reconstructs what was observable. A pinned publication answers which
dataset was actually approved. Their answers can differ.

[dimensions.py](../../src/marketlake/dimensions.py) separates ID from symbol.
In the synthetic [catalog](../../fixtures/instruments.jsonl), I1 changes display
name from SIM1 to SIM1B at 2025-01-02 00:00 UTC. Match the stable ID and
effective interval, filtering on known_at_ns first. A future symbol must not
leak into earlier research. The dimension parser rejects overlapping intervals.
A left join exposes a missing mapping instead of silently dropping an event.
The catalog is small enough to broadcast to workers. Gold remains keyed by ID.

## 4. Trace a moved trade through the system

Read [test_move_queue_and_backfill](../../tests/publications.py) and
[pipeline.py](../../src/marketlake/pipeline.py) together. A publication ID
is a unique run label. P0, P1 and P2 here are shorthand for those IDs.

| Step | Internal work | Approved minute rows |
|---|---|---|
| Publish P0 | I1 trades 10 units on Jan 1 and 20 units on Jan 4 | I1 on Jan 1 and Jan 4 |
| Receive T1.1 | Changes I1 on Jan 1 to I2 on Jan 2. Receipt trails the event by more than seven days | Still P0 |
| Request Jan 2 only | The old Jan 1 row would survive. Reject the range | Still P0 |
| Request Jan 1–2 | Rebuild both days. Copy Jan 4. Reprocess the source archives independently and compare | P1 has I2 on Jan 2 and I1 on Jan 4 |
| Retract T1 | No trade remains on Jan 2 | P2 has only I1 on Jan 4 |

affected_days uses a left semi join. It retains every historical row whose
identity is present in a changed batch. Projecting day numbers from that set
includes both endpoints. Incremental work removes complete old day slices
and adds recomputed ones. This handles the special case of zero replacement
rows. A simple upsert of newly computed bars cannot delete a key absent from
its input.

The window rank may shuffle all history and sort groups. With n records, the
comparison sort can cost O(n log n). Let a be resolved events on affected days
and g the total number of output rows. Aggregating those days normally visits
a rows after filtering, but we still scan history to choose winners and copy
O(g) outputs. This is incremental aggregate computation with complete exports.
A smaller affected set alone does not prove a speedup.

## 5. Why a partially written table stays invisible

```mermaid
flowchart TD
    A[Archive and verify] --> B[Commit Bronze and Silver]
    B --> C{Quality and age eligible?}
    C -->|No| H[Keep old publication]
    C -->|Yes| D[Write candidate Gold]
    D --> E[Export and reconcile]
    E -->|Mismatch or interruption| H
    E -->|Pass| F[Replace approved pointer]
    F --> G[Reader pins manifest]
```

The CLI calls publish with either a source path or an inclusive date pair.
A context manager holds a nonblocking local file lock while the writer owns the
operation. The state remembers an interrupted input. A callback passed into
process_batch records completed stages and allows a controlled exception
immediately after a commit. The retry repeats safe stages, preserving file
positions and revision keys. The ledger records the attempts.

[snapshots.py](../../src/marketlake/snapshots.py) writes to a fresh run
directory. A Delta version number is local to one table path, so each new
candidate table starts at zero. Its export is read from that specific version.
DuckDB checks keys, publication ID and daily rollups. A backfill also compares
the entire candidate to a fresh replay using EXCEPT ALL in both directions.
Why ALL? A set comparison can hide an extra copy of a correct row.

atomic_json flushes a temporary file in the same directory and replaces the
control file in one rename. A reader sees the previous pointer or the new one.
The manifest hash is stored separately in that control file. Changing even one
byte of an approved export triggers a read failure. The guarantee assumes a
trusted single-host filesystem and one writer. It does not cover distributed
writers, malicious replacement of the entire trust root or power-loss durability.

## 6. Verify the claims

Follow [the runbook](../gold.md). Use make gold-test to execute the two Spark
suites. Three injected exceptions check different points in the write sequence.
For a partial export the candidate already has minute data. The reader must
still see the previous VWAP of 101.33333333. A successful retry returns 102
after the retraction. Reopen the original snapshot and expect 100.66666667.

The [raw audit](../../scripts/audit_gold.py) intentionally avoids the Spark
aggregation code. It reads the pristine generated events, sorts by the contract,
groups in Python and compares every ordered key and value with DuckDB. Its
[recorded output](../results/phase-2-gold.json) covers revision-zero traffic.
Correction and disagreement coverage comes from the smaller adversarial tests.

If the current publication appears stale, start with make health. A pending
queue needs a backfill. An interrupted ingestion needs the same manifest.
An unavailable instrument can indicate an incorrect clock or a missing
catalog interval. A digest mismatch warrants restoring a retained verified
copy. Never edit the recorded digest to match damaged bytes.

## 7. Exercises and checkpoint

1. Add five units at 99 to the 10:02 minute. Predict the new daily low,
   closing price and VWAP if that trade is last.
2. Move T1.1 to a new instrument but keep the minute identical. Explain
   why both instruments are repaired by one affected day.
3. Give a counterexample to comparing sets when validating an export.
4. Inject a failure at GOLD_DONE. Predict the ledger, active ID and next
   safe action. Explain which additional failure boundaries appear in Snowflake.

[Solutions](solutions.md) · [Interview practice](../interview/README.md)

- [ ] Calculate daily VWAP from sums and explain the mean-of-means error.
- [ ] Trace the window, tombstone, time filter and symbol lookup.
- [ ] Explain why an emptied bucket requires explicit removal.
- [ ] Reproduce a verified snapshot and distinguish local evidence from cloud evidence.

Next study the [Phase 3 publishing boundary](../../ROADMAP.md). Two independent
systems will need the same visible-result guarantee across a file transfer.
