# Phase 11 · From exchange prints to a verifiable SQL day

## Before opening Spark

Know how to group rows by a key, multiply decimal numbers and read a SQL transaction.
Review the [clock exercise](phase_0.md), [Spark workers](phase_6.md) and
[SQL transactions](phase_7.md). The core question is whether we could have
missed, repeated or reordered an execution while converting files into bars.

A spot trade gives a price in quote currency per unit of the base asset and
a quantity in base units. BTCUSDT means BTC priced in USDT. Binance publishes
two useful files for one UTC day, the individual trades and its own one-minute
summaries. Reconstruct the bars from trades first. Use the summaries to
challenge the result. Both sources come from the same venue, so agreement
alone cannot establish that the venue recorded every real trade.

## Follow one minute

1. Open the [ten archive hashes](../../configs/spot.json). Find the two BTCUSDT
   entries. [sources](../../src/marketlake/spot.py) checks both downloaded ZIPs
   against the named sidecars and pins. The first accepted hash for another
   date is cached locally. A hash detects changed bytes. It cannot explain a correction.
2. [normalize](../../scripts/spot_pipeline.py) reads seven fields per line.
   A time of `1735689600000000` on 1 January 2025 is microseconds since the
   Unix epoch. Multiply by 1,000 to get nanoseconds and divide by
   60,000,000,000 using integer division. The UTC minute key is **28,928,160**.
   Older daily files through 2024 use milliseconds. Reject anything outside that date.
3. Spark persists one typed Delta table per symbol and day. The key within a
   symbol is a numeric execution ID. Exact distinct count detects repetitions
   within a file, and ID range checks reject overlap with another day.
   Group by event minute and order by timestamp then numeric ID. Lexical
   ordering puts "10" before "9" and could swap open and close.
4. [aggregate](../../src/marketlake/gold.py) uses integer lots of 0.00000001.
   Volume is the sum of lots multiplied by the lot size. Notional is the sum
   of price times quantity. VWAP is notional divided by volume, rounded once
   to eight decimal places using ties to even. The first real BTC minute had
   2,631 executions, volume 8.21827000 BTC and notional 768978.75522470 USDT.
   Dividing gives **93569.41974706**. Open was 93576.00 and close was 93610.93.
5. [compare](../../src/marketlake/binance.py) checks OHLC, volume and count
   at all 1,440 possible minutes. If a candle is flat at the prior close
   with no trades and no volume, the absence of an aggregate can be legitimate.
   A missing official row fails the day. VWAP is derived separately.
6. A DuckDB read checks the Parquet values before the directory rename.
   [load](../../scripts/spot_store.py) copies only active minutes in one
   PostgreSQL transaction per day. Compare every stored value before commit.
   A repeated key with different values is an error. A process can die after the
   database commits but before [the controller](../../scripts/spot.py) advances
   the date. Replay verifies the same key and can safely finish.
7. Read the [daily view](../../sql/postgres/spot.sql). Each day combines
   notionals and volumes before division. A close-to-close return equals
   today's close divided by yesterday's close minus one. A missing prior day
   makes a one-day return unknown. Partition the lag by symbol.

## Debug and measure

Run `make spot-test` after [setup](../testing.md). The test deliberately provokes a
Spark timestamp error and checks that it is the expected rejection. Inspect
[the fixture](../../tests/spot_engine.py) and [offline tests](../../tests/test_spot.py).
If a real day fails, inspect the exception, `runs/*/failed.json`, archive name,
timestamp unit and checksum. A failed SQL load can leave a fully validated
day on disk. Repair the database connection and rerun with `--postgres`.
Never edit the manifest to bypass a mismatch.

For n trades, decoding and the input scan are linear. Exact distinct counting
can shuffle O(n) keys. Minute aggregation sends partial results between workers.
The driver collects at most 1,440 bars per day. Checking neighboring ID ranges
reads one manifest per existing day for the symbol. Over long histories that
repeated scan can become quadratic. The [measured replay](../results/phase-11-real.json)
still reads bytes for hashing even when it schedules zero Spark tasks.
Two worker processes share the CPU and disk of one machine.

## Read the daily benchmark

[The comparison](../../tests/spot_increment.py) gives two empty directories
identical cached ZIPs. One branch processes five symbol-days in a single run.
The other advances a simulated UTC clock and saves three first-day partitions.
It then adds two second-day partitions. A second call for the same date must
return an empty plan. Finally it verifies all five outputs using the same
publication IDs, trade counts and ordered row hashes as the full build.

The cost of a daily update matters to an operator who already has the first
day. To compare the cost of building everything from scratch, add the first
day's runtime to the update. Starting Spark twice can make that sum higher.
The two-day publication lag is a local scheduling choice. It cannot guarantee
that an upstream archive is available.

## Exercises and interview practice

1. IDs 10 and 9 share a timestamp and arrive in that order. Their prices and
   quantities are (12, 2) and (9, 1). Predict OHLC, volume, notional and VWAP.
2. The next minute has one unit at 20. Why does averaging minute VWAPs fail?
3. A scheduler has saved January 2 as the next day. On January 6 UTC the
   downloader fails on January 3. What should a retry on January 6 request?
4. Can these archives establish what a strategy knew at an exact historical
   instant? What else would you capture?

Check the [worked answers](solutions.md#phase-11). In an interview, explain
why a checksum, a unique key and a candle comparison answer different questions.
Before moving on, reproduce a real minute, locate the two executor task counts,
and name the precise boundary at which each storage system becomes visible.
