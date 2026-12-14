# Phase 4 · Can another researcher reproduce your numbers?

**Prerequisites.** Review [visible revisions](phase_2.md) and the
[publication pointer](phase_3.md). You should be able to read a Python
dictionary, compare decimal numbers and describe a SQL join. Start with
`make research-test` in the [engine environment](../testing.md).

## 1. A research question with two dates

A researcher notices an unusual daily return. You look at the latest data
and cannot reproduce the return. An exchange corrected a trade after the
analysis ran. Both of you can be right about the values you observed.

A **panel** has a consistent observation unit such as one instrument per UTC
day. The day describes when trading happened. The publication ID tells you
which version of history produced the numbers. Availability tells you when
that version entered the local publication process. For this project a row
is usable only when both conditions hold.

```text
end of UTC day <= requested cutoff
publication availability <= requested cutoff
```

Equality matters. A publication arriving five nanoseconds after the day
ends remains invisible at day end. The query uses integer nanoseconds to
preserve that boundary. A request for the current version at an earlier
cutoff can therefore return an empty result. To reconstruct an earlier
analysis, provide its archived ID. This interface deliberately does not
guess which version a researcher saw.

## 2. Follow one minute through the SQL

The first two I1 trades in the [seeded example](../../configs/local.json)
give us a pencil-and-paper check. Both times fall in minute 28,928,160.
It starts at 2025-01-01 00:00 UTC. Divide nanoseconds by 60,000,000,000
and keep the integer quotient. For days, divide by 86,400,000,000,000.

| Trade | Lots | Original price | Original amount | Corrected price | Corrected amount |
|---|---:|---:|---:|---:|---:|
| First | 15 | 100.63 | 1,509.45 | 123.45 | 1,851.75 |
| Second | 16 | 100.37 | 1,605.92 | 100.37 | 1,605.92 |
| Total | 31 | | 3,115.37 | | 3,457.67 |

The old VWAP is 3,115.37 / 31 = **100.49580645**. The corrected VWAP
is 3,457.67 / 31 = **111.53774194**. A new revision of the first trade
leaves volume at 31. Treating the correction as another trade would give
46 lots. The [change query](../../sql/research/changes.sql) reports one
changed minute and both VWAPs. The old file remains readable.

Try the [runbook](../research.md) and predict the output before each
command. Read [research.query](../../src/marketlake/research.py) first.
`read_snapshot` verifies the approved ID and hashes. Then `register` maps
three pinned Parquet files to DuckDB views for that connection. Parameters
are bound as values, so an instrument name cannot change the SQL text.
The fixed query names constrain which file the runner opens. A DuckDB
relation describes work. Calling `fetchall` or `write_parquet` consumes it.

## 3. Five SQL techniques you can reuse

| Question | Technique | Mistake to watch for |
|---|---|---|
| Which minutes did I trade? | [Half-open range](../../sql/research/minutes.sql) | Inclusive upper bounds count the boundary twice in adjacent requests. |
| Which instruments traded the most dollars? | [DENSE_RANK](../../sql/research/ranking.sql) over each venue and day | Multiplying volume by the close changes the answer when prices move. Rank on summed notional. |
| Did we have quotes when trades occurred? | [Full outer join](../../sql/research/coverage.sql) and conditional counts | Inner joins silently remove the minutes with missing observations. |
| What changed between versions? | Join stable keys and use `IS DISTINCT FROM` on the tuple of values | Comparing IDs as part of the join prevents matching different versions of the same minute. |
| Which daily values were usable at T? | [Filter both clocks](../../sql/research/panel.sql) and carry ID and adjustment convention | An earlier market date alone cannot establish data availability. |

Work through coverage with trade minutes {0, 1} and quote minutes {0, 3}.
The union has three keys. One minute has both, one has a trade without
a quote and one has a quote without a trade. There are 1,440 − 3 = 1,437
silent minutes. A locked bid and ask have a spread of zero. An absent quote
has no spread observation. Replacing the latter with zero would bias a
liquidity study. This query reports extrema of observed spreads only.

Read the test for `test_panel_cutoffs_and_persistence` in
[research_sql.py](../../tests/research_sql.py). A fictional publication A
is available five nanoseconds before day end, and B five after. The first
boundary tests an incomplete day. The second tests an unavailable correction.
At the exact second cutoff the test writes Parquet and compares all 17 fields
of the first row to a manually specified tuple. The larger audit independently
recomputes the economic values from the raw JSONL using Python Decimal.

## 4. Check the model against a real feed

[binance.py](../../src/marketlake/binance.py) separates four issues.

1. **Provenance.** Compare the publisher's checksum and downloaded bytes
   with the committed digest. A compressed archive can be intact but belong
   to the wrong date, so also check its member name and every timestamp.
2. **Units.** Scale 2024 spot milliseconds by 1,000,000 and 2025 microseconds
   by 1,000 to get nanoseconds. Reject times outside that archive's UTC day.
   An example of 0.17490000 ETH becomes 17,490,000 integer storage units.
   Multiply the summed units by 0.00000001 to recover ETH. Use Decimal so
   a binary float approximation cannot lose a lot.
3. **Ordering.** Equal timestamps can contain several trades. The adapter
   uses the numeric trade ID as a sequence. A Python set detects repeated
   IDs. A generator yields serialized rows to the bounded batch writer.
   Downstream classification still materializes a batch on the driver.
4. **Coverage.** [public_check.py](../../scripts/public_check.py) feeds those
   rows through Bronze, Silver and Spark aggregation, then compares a
   dictionary of actual bars to the official candles for each UTC minute.

`compare` visits all 1,440 possible buckets. The result is an exact match,
a verified inactive minute, a missing candle, a missing trade bar or a
value mismatch. A valid inactive candle has zero trades and volume, flat
prices and the previous close when available. MarketLake emits no trade bar
for it. The [evidence](../results/phase-4-public.json) shows 29 such minutes
across two days. Investigate an unexpected gap before filling any price.
Without recorded receipt times we cannot infer the information available to
a historical live trader. These checks validate reconstruction only.

## 5. Measure the same result twice

Read [measure.py](../../scripts/measure.py). The initial 100,000 events are
an independent smoke run. In the correction experiment, remove the last
event first, leaving 99,999. Add a single revised record so the full batch
still fits the 100,000-row limit. Every trial has the same final history.

```text
build an approved initial publication once
for each trial in alternating order
    full          publish all 100,000 records into a new root
    incremental   start with a copy of the initial root and publish one revision
    stop the timer once publication finishes
    compare every financial field in both directions
    check that the incremental update changed exactly one minute
```

The full path pays to ingest all the history. The incremental path has
prior state. Copying that root to reset the experiment sits outside the
timer. Both paths publish standalone exports. Incremental processing still
reads existing history and copies the untouched day. A speedup on this
example cannot establish how runtime scales with years of trades.

`EXCEPT ALL` preserves duplicate multiplicity. If the left side has two
copies of a row and the right has one, one row remains. Reversing the
comparison also detects missing rows. Exclude only the run-specific ID.
The three timings and median for each method are summarized in the
[performance report](../performance.md). Compute percentage time saved as
100 × (full time − incremental time) / full time.

## 6. Inspect the cost of a query

[layout.py](../../scripts/layout.py) writes identical rows to a single file
and to one file per day. Compare the [plans](../results/phase-4-layout.json).
The partitioned plan reports `Scanning Files` equal to `1/2`. DuckDB
eliminates one file using the folder name. Opening files, reading metadata
and grouping still cost time. Here a very small single file was competitive.

With n bounded rows, hash joins usually take roughly O(n) time and O(n)
space. Sorting for ranking and logical hashing can take O(n log n). A scan
can scale with all rows even when few match. The public comparison needs
a set of trade IDs and at most 1,440 bars per day. The bounded client audit
holds Python rows in memory. Measure the actual working set before changing
the file and batch limits.

## 7. Debug in this order

| Observation | First check |
|---|---|
| A daily export is empty | Inspect selected ID, availability, cutoff units and day end. |
| Every archive timestamp is wrong | Check the archive year, unit multiplier and UTC interval. |
| A close differs by one tick | Inspect same-time ordering and the final trade in that bucket. |
| Total rows agree but hashes differ | Compare stable keys, decimals and duplicates. Physical encoding and other run metadata can vary. |
| More partitions give slower results | Check file count and sizes, the scan operator, warm trials and planning overhead. |

Run `make research-test` and `make test`. Then read
[test_public.py](../../tests/test_public.py) and find the bad checksum,
wrong timestamp unit, duplicate ID and missing-candle examples. Use
`make reproduce` with cached dependencies for the longer verification.

## 8. Exercises and checkpoint

1. A publication is available 10 ns before midnight. Can the current day
   enter a daily panel 1 ns before midnight? What about exactly at midnight?
2. Trades occupy minutes {2, 3, 8} and quotes occupy {1, 3, 8, 9}. Compute
   overlapping, unquoted trade and silent minutes.
3. Change a bar's high while keeping its VWAP and volume fixed. Predict
   the result from the change query and identify the relevant SQL expression.
4. Derive the corrected VWAP in section 2 from the original amount and the
   first trade's price change alone.
5. Why can a scan of one out of two files be slower than reading one file?
   Design a follow-up experiment with 30 days of data.

Check the [solutions](solutions.md) and [interview prompts](../interview/README.md).
You are ready for the final audit when you can independently trace a correction,
explain the two clocks, distinguish a zero-trade minute from missing data and
defend a measured result without extrapolating beyond this experiment.
