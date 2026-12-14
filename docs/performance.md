# Phase 4 · Quality and performance evidence

This is a bounded local experiment with synthetic USD events. The public
ETHBTC check is a separate correctness experiment. No provider compute was
started. Live costs and warehouse times are unmeasured.

## Workload and controls

The [raw report](results/phase-4-benchmark.json) records macOS on arm64,
8 logical CPUs reported, Python 3.12.6, Java 17.0.9, Spark 3.5.5 local[2],
Delta 3.3.1, PyArrow 19.0.1 and DuckDB 1.3.2. Spark uses UTC, two shuffle
partitions and one Delta snapshot partition. See [instructions](research.md)
and the [seeded inputs](../configs/local.json). Hashes, IDs, raw timings,
schemas and task counters are retained alongside the results.

The initial report records the Git base at the time of the experiment
in `revision`. Phase 4 code was in the working tree. Its package digest is
`smoke.manifest.code_hash`. The reproduction driver records the base explicitly
and hashes additional scripts. Run IDs and creation times change on replay.
Compare `logical` in each section for cross-run checks. The measurement
orders all fields, excludes only publication ID, serializes ordered arrays
with decimal strings and hashes the compact JSON bytes. Within one publication,
the [Phase 3 bridge](cloud.md) includes the ID and has a separate encoding.

## 100,000-event initial publication

| Observation | Result |
|---|---:|
| Synthetic trades / quotes | 50,000 / 50,000 |
| Instruments / UTC days | 10 / 2 |
| Generation / Spark startup | 0.688 s / 2.153 s |
| Discovery to Bronze / Bronze to Silver | 11.214 s / 4.841 s |
| Silver to Gold / Gold to exported | 7.386 s / 0.881 s |
| Start of generation to approval | 27.264 s |
| Throughput over that interval | 3,668 events/s |
| Python driver peak RSS at approval | 471,924,736 bytes |
| Managed root at approval | 76 files / 58,870,991 bytes |
| Spark input / shuffle write / shuffle read | 27,021,629 / 36,263,752 / 36,263,752 bytes |
| Independently verified output | 28,800 minutes / 20 daily rows / 28,800 quote summaries |

The overall interval includes generation, local session startup, ingestion,
aggregation and approval. It excludes subsequent quality queries, raw
recalculation, panel export and repeated deliveries. Ledger intervals use
stage timestamps. Total wall time uses a monotonic clock. Spark task metrics
sum bytes over tasks, including repeated work. Managed storage excludes log
files, the original generator directory and later experiment copies.

The five-minute target held on this run. The local machine did not expose
total process-tree RSS. Python memory alone cannot establish the 4 GB target.
On Linux the [runner](../scripts/reproduce.py) samples the child process
tree every 250 ms. Sampling can miss short peaks and shared memory can be
counted more than once. The CI smoke sample includes its audit and exports.

## Quality checks

All 100,000 physical rows were accepted. There were zero invalid rows,
duplicate rows, conflicts, retractions, late or skewed receipts, queued
records or unpublished batches in the clean fixture. The publication was
about 1.45 seconds old at the health check. Three submissions returned the
same approved manifest. These are measurements of a clean input. See the
[ingestion](../tests/delta_ingestion.py) and [failure](../tests/publications.py)
fixtures for deliberate invalid rows, replays, holds and three crash recoveries.

The separate Python reduction in [audit_gold](../scripts/audit_gold.py)
checked prices, exact totals, counts, keys and quote statistics against raw
events. The persisted 20-row panel was checked against the verified daily
rows plus provenance and cutoff fields. The [small independent panel](../tests/research_sql.py)
additionally checks a full hand-calculated row. The smoke panel was empty
one nanosecond before publication availability.

## Full refresh versus incremental repair

Use the first 99,999 events, then revise the first trade to 123.45. Its receipt
is one minute after the original event. Both paths end with the same 100,000
physical records. The full path starts empty with one combined batch. The
incremental path starts with an existing publication and consumes only the
revision. Resetting the prior root by copying it, input generation, audit and
comparisons are outside these timings. The Spark session is already warm.
Alternate the order within each pair. Time each call through local approval.

| Trial | Full refresh | Incremental | First to run |
|---|---:|---:|---|
| 1 | 13.810 s | 10.584 s | Full |
| 2 | 16.231 s | 10.640 s | Incremental |
| 3 | 16.436 s | 12.420 s | Full |
| Median | **16.231 s** | **10.640 s** | |

The incremental median was 34.4% lower. All six outputs agreed across the
three tables using bidirectional `EXCEPT ALL`. Each incremental diff found
the one corrected minute. Only one day needed aggregation versus two for
full refresh. The incremental trials still ran 141 Spark tasks versus 108
for full rebuild and read roughly 30.8 MB versus 27.0 MB. Existing-state
checks, history resolution and the standalone copy of the other day still
cost work. These timings do not predict large-history performance.

## One file versus partitioning by UTC day

Both variants were written from the same approved minute export by DuckDB
with Snappy compression. The [layout experiment](../scripts/layout.py)
compared all source and rewritten rows both ways before querying. Each
query groups one UTC day by instrument and sums volume and notional. One
DuckDB thread, the same connection for timings, 11 alternating warm
repetitions per variant and exact result comparison. The first execution
in that connection is separate. Filesystem caches were not cleared. No
cold-disk claim is supported.

| Layout | Files | Bytes | First execution | Warm median |
|---|---:|---:|---:|---:|
| Single | 1 | 545,740 | 3.533 ms | 1.476 ms |
| Day directories | 2 | 554,909 | 2.477 ms | 1.671 ms |

The [plans and individual timings](results/phase-4-layout.json) show file
pruning to 1 of 2. The partitioned median was 13.2% higher in this series.
Keep the single file for this fixture. Additional days and sufficiently large
files would justify a new measurement. The current bounded driver and
100,000-row batch cap do not establish a five-million-event result.

## Fresh reproduction

The [independent execution receipt and raw samples](results/phase-4-reproduction.json)
record a new namespace with the same software and event inputs. All eight
steps passed. The initial publication took 24.064 seconds. The full and
incremental medians were 13.573 and 10.855 seconds, about 20.0% less time
for the incremental path. The single-file and day-partitioned warm medians
were 1.379 ms and 1.907 ms. Both timing series are small and subject to
background load. The fresh run reproduced the same economic hashes, panel
values and layout query result. The two local timing series support the same
choice for this fixture. Re-evaluate at other scales.

## Independent archive reconciliation

| ETHBTC date | Unit | Trades | Exact active minutes | Flat zero-trade minutes | Missing or different |
|---|---|---:|---:|---:|---:|
| 2024-01-01 | ms | 38,696 | 1,426 | 14 | 0 |
| 2025-01-01 | µs | 25,366 | 1,425 | 15 | 0 |

All four archives matched their SHA-256 pins. [Results](results/phase-4-public.json)
account for 2,880 scheduled UTC minutes. Active bars match each OHLC field,
base volume and trade count exactly. The 29 inactive candles carry a price
with zero trades and volume. The corresponding sparse trade table contains
no rows in those minutes. A second download into an empty cache produced
an identical report. This comparison covers two selected days for one pair.

## Phase 5 release rerun

The [release audit](results/phase-5-audit.json) verified the same economic
results as Phase 4. The initial 100,000 events took 26.051 seconds from
generation to approval. Python driver peak RSS was 642,416,640 bytes.
This local measurement excludes JVM memory. The Mac was shared with other
checks during the audit, so differences between phases cannot be attributed
to a single code change.

| Correction trial | Full refresh | Incremental |
|---|---:|---:|
| 1 | 15.850 s | 11.456 s |
| 2 | 15.159 s | 10.950 s |
| 3 | 14.103 s | 10.866 s |
| Median | **15.159 s** | **10.950 s** |

The one-trade correction took 27.8% less time at the median with an existing
publication. All six outputs had identical logical rows and one publication
ID. Both paths now scan the pinned Silver history and sort row digests to
compute that ID. This cost grows with history even when only one day needs
new bars. Three pairs on one machine cannot predict performance at scale.

The [raw measurements](results/phase-5-measurements.json) also show a
1.180 ms warm median for a single file and 1.261 ms for day partitions.
Pruning a file still gave no median speedup on this two-day fixture.
