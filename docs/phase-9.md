# Phase 9 · One million events, worker loss and query plans

## 1. Objective

Measure how much work one host can finish correctly. Test whether adding
a worker or a time key helps, whether Spark can recover a live partition,
and how selectively PostgreSQL can retrieve ten minute bars.

## 2. Functionality

Ten independent daily publications cover January 1–10, 2025 UTC. Each
has 50,000 trades and 50,000 quotes. A separate Spark query combines
all ten pinned Silver snapshots in one action. Two further experiments
isolate an executor loss and a database access path.

## 3. Files and responsibilities

| Code | Responsibility |
|---|---|
| [Daily run](../scripts/scale_publish.py) and [metrics](../scripts/measure.py) | Generate, publish, replay, independently certify, read Spark counters |
| [Query](../scripts/scale_query.py) and [report](../scripts/scale_report.py) | Compare layouts with identical keys and values, reject incomplete runs |
| [Launcher](../src/marketlake/standalone.py), [session](../src/marketlake/engine.py), [drill](../scripts/worker_loss.py) | Limit fault injection to one owned worker, check task history |
| [SQL integration](../tests/postgres_engine.py) | Alternate plans on one temporary copy of the approved minutes |
| [Makefile](../Makefile) and [CI](../.github/workflows/ci.yml) | Keep one output root per run, repeat recovery in Linux |

## 4. Concepts

Throughput divides validated events by elapsed time. Speedup divides
the one-worker median by the two-worker median for the same query.
Skew here is the largest partition divided by the mean across eight
partitions. A retry repeats work. A replay executes the job again.

## 5. Decisions

Preserve the 100,000-row manifest cap. Keep the publisher's bounded
Python validation and independent audit. Give each day its own lake
to isolate the cost of a new publication. This avoids repeated scans
of growing history and does not test cross-day revision handling at scale.
The [earlier incremental experiment](performance.md) addresses a different
question. Keep production partitioning unchanged pending a workload with a
clear latency benefit.

## 6. Walkthrough and controls

* Spark 3.5.5 and Delta 3.3.1. Single host per run, loopback, one core
  and 768 MiB executor heap per worker. Seed starts at 42 and increments
  with the day. No external feed.
* Validate each publication against raw JSONL with an independent Decimal
  oracle. Submit it a second time and require identical metadata. For
  query trials, label I1–I8 HOT. Cache a projection of the pinned Silver
  events. Use the audited Gold exports via DuckDB to independently derive
  43,200 label-minute tuples of count, lots and notional in cents.
* Start four fresh applications with 1, 2, 2, 1 workers in that order.
  Disable adaptive execution for this comparison. Shuffle into eight
  partitions by label alone or by label and minute. Capture actual
  partition IDs. In each application run one warm-up pair, then four
  pairs with alternating order. Time `collect()` including transfer to
  Python. Exclude cache fill, sorting and comparison. Validate **every**
  tuple after each of 40 actions. Each executor must perform tasks.
* In a separate Spark application, hold two active tasks at a barrier,
  terminate one owned worker and executor, release the survivor, verify
  the failed partition, compare totals with a 55-event arithmetic cycle
  and repeat all eight partitions.
* In PostgreSQL 18.7 on Linux, copy 28,800 reconciled minutes from the
  Phase 6 fixture into a temporary heap. Analyze once. Alternate six
  pairs with and without the composite index. Verify the ordered rows
  against the original publication before every measured execution.
  Keep planner defaults. Record `EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)`.

## 7. Run

Follow [setup](testing.md). Use fresh run paths. The scale check left
about 1 GiB including inputs and logs on the Mac. Allow additional
temporary space. The worker drill uses only processes it starts.

```sh
export MARKETLAKE_DELTA_JARS="$(bash scripts/delta_jars.sh)"
make check research-test
make scale-check RUN_DIR=work/scale
make worker-loss RUN_DIR=work/loss
python scripts/scale_report.py work/scale
```

For the database comparison, follow [the PostgreSQL commands](phase-7.md).
Read `index_study` inside the resulting `verified.json`. The temporary
server requires OS shared memory, which was unavailable in the Mac sandbox.

## 8. Observations

### Linux reproduction

[Raw daily receipts](results/phase-9-days.json) show 500,000 trades and
500,000 quotes. The independent audit checked 144,000 minute bars, 100
daily bars and 144,000 quote summaries. A replay preserved every daily
approval. On the GitHub Linux runner with Python 3.11 and Java 17, the
ten publish calls took 324.613 s combined (3,081 events/s). Including
generation, replay and checking, elapsed time was 356.772 s (2,803
events/s). The two executors completed 709 and 721 publication tasks.
Spark reported 166.86 aggregate executor CPU seconds, 406,985,104
shuffle bytes written, 53,478,352 maximum task execution bytes and zero
spill. Python driver peak RSS was 554,946,560 bytes.

[Raw query trials](results/phase-9-queries.json) include every warm-up,
per-executor task counts, per-partition event counts and resource counters.
Each cell shows median [min, max] seconds over eight measured actions.

| Shuffle key | One worker | Two workers | Speedup | Largest partition | Max / mean |
|---|---|---|---|---|---|
| Label | 0.751 [0.720, 0.863] | 0.695 [0.560, 0.790] | 1.08× | 800,000 | 6.400 |
| Label and minute | 0.776 [0.723, 0.986] | 0.723 [0.580, 0.987] | 1.07× | 126,994 | 1.016 |

The four applications matched the Mac digest for all 43,200 grouped
counts, amounts and quantities. The extra key reduced the maximum
partition size by 84.1%, yet the two-worker median rose by 27 ms.
The Linux run and the Mac run both show that better balance alone
is insufficient evidence of a faster query.

### Independent Mac run

[Mac measurements](results/phase-9-mac.json) cover arm64, Python 3.12.6
and JDK 17.0.9. The two executors completed 763 and 747 publication
tasks. The ten publish calls took 221.912 s in total (4,506 events/s).
Generation, publication, replay, reading the quality table, storage
counts and independent reconciliation took 244.187 s (4,095 events/s),
excluding cluster startup and shutdown. The ten lake directories totalled
580,148,823 bytes.

Spark reported 99.34 aggregate executor CPU seconds, 406,997,087
shuffle bytes written, 53,478,352 bytes maximum task execution memory
and zero memory or disk spill during publication. Peak Python driver
RSS was 614,957,056 bytes. These counters have different scopes. Neither
memory figure measures whole-machine RAM. CPU excludes other processes.

Each entry uses eight timed actions. Time is median [min, max] in seconds.

| Shuffle key | One worker | Two workers | Speedup | Largest partition | Max / mean |
|---|---|---|---|---|---|
| Label | 0.577 [0.538, 0.601] | 0.529 [0.430, 0.676] | 1.09× | 800,000 | 6.400 |
| Label and minute | 0.644 [0.610, 0.673] | 0.534 [0.418, 0.655] | 1.21× | 126,994 | 1.016 |

Adding the minute spread work across all eight partitions, up from
three. It also raised shuffle writes from 7,998,092 to 8,502,801 bytes.
The two-worker medians differ by only 4.4 ms with wide overlapping ranges.
Neither layout spilled. The original [Mac day receipts](results/phase-9-mac-days.json)
and [all Mac timing trials](results/phase-9-mac-queries.json) were
recovered during the final audit. The Linux trials remain separate.

### Worker recovery and SQL

[Mac worker log summary](results/phase-9-loss.json) shows stage 0,
partition 1, attempt 0 lost with executor 1. Executor 0 completed
attempt 1. From initiating the failure to collecting the result took
0.446 s in this one trial. Each run returned 1,000,000 synthetic trade
contributions, 3,000,000 lots and 314,999,965 cents. This separate
arithmetic test does not increase the published event count.
The [Linux repeat](results/phase-9-linux-loss.json) lost executor 0
and retried on executor 1. The same totals arrived in 0.853 s.
See the [engine job](https://github.com/harshikbenz/MarketLake/actions/runs/50719439446/job/156508024490).

[SQL plans and trials](results/phase-9-index.json) cover I1 in the
half-open minute interval [28928160, 28928170). Both paths returned the
same ten time and VWAP pairs. The first scan filtered 28,790 rows.

| Warm plan | Median execution | Range | First root local hits / reads |
|---|---|---|---|
| Sequential scan and sort | 1.443 ms | 1.426–1.455 ms | 576 / 0 |
| Composite B-tree index scan | 0.0105 ms | 0.009–0.013 ms | 4 / 0 |

This measures server execution on cached temporary data. Index creation,
planning, network time and client work are excluded. The serving table
already has this key. This comparison supports the existing schema.

## 9. Tests

[Offline scale tests](../tests/test_scale.py) recalculate the results and
reject drift. [Cluster tests](../tests/test_standalone.py) reject missing
events, a wrong retry executor and attempts to trigger loss twice. The
integration paths verify actual values. CI replays the loss drill and
SQL comparison and checks the committed scale evidence. A manual workflow
dispatch or a push with `[scale]` in the commit message adds the full
study. Routine pushes skip that job.

## 10. Acceptance

P9 has volume, query, skew and recovery evidence plus a Linux SQL
comparison. Check [the ledger](acceptance.md) and the exact revision's
workflow before using these results. No minimum speedup was required.

## 11. Failure diagnosis

A worker-loss message is expected during the drill. A missing removal,
wrong stage, duplicated partition or changed value fails verification.
Inspect the application event log and `services` directory. A SQL plan
that no longer uses the index fails the planned comparison even if its
rows match. Inspect statistics and selectivity before rerunning.

## 12. Learning

[Lesson and five exercises](learning/phase_9.md) · [Answers](learning/solutions.md)

## 13. Limits

One host and shared storage per run. Ten independent approvals, no
million-row atomic write. The dense fixture has one revision per identity
and prices in whole cents. The specialized query assumes those conditions.
The loss drill exercises a read-only computation. Host failure, side effects,
network partitions and sustained throughput remain outside this study.

## 14. GitHub

[SQL implementation](https://github.com/harshikbenz/MarketLake/commit/116504d)
and [verified SQL job](https://github.com/harshikbenz/MarketLake/actions/runs/50717961909/job/156503384777).
[Scale implementation](https://github.com/harshikbenz/MarketLake/commit/408ccf2)
and [Linux measurements](https://github.com/harshikbenz/MarketLake/actions/runs/50719439446/job/156508024901).
See [phase history](https://github.com/harshikbenz/MarketLake/commits/main/docs/phase-9.md)
and [Actions](https://github.com/harshikbenz/MarketLake/actions) for the
evidence revision.

## 15. Next

Phase 10 repeats the zero-cost workflow from a fresh checkout, audits
requirements and links the portfolio and interview material to evidence.
