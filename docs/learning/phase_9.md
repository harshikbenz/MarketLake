# Phase 9 · What actually got faster?

## Start with a question you can falsify

Study the [PostgreSQL lesson](phase_7.md) first. Suppose a researcher asks for
the first ten VWAPs for instrument I1. Can a B-tree avoid reading most of
the 28,800 minutes? First pin the publication. Fix the venue, instrument
and interval. A faster answer from another snapshot would be a bug.

### Walk the plan

Open [Warehouse.compare_index](../../tests/postgres_engine.py). The first
query reads the approved table through the independent reader. Its ten
ordered pairs are the reference. For the experiment, `CREATE TEMP TABLE
probe AS TABLE ...` copies the rows without the primary key. Dropping the
real key would remove a correctness constraint and risk concurrent readers.
A heap is the collection of table pages. A sequential scan tests each row.
An index contains sorted keys with references to rows. With three equality
predicates the fourth column supplies a contiguous time range. For a first
bucket of 100, `>= 100 AND < 110` includes 100 through 109. The next interval
can start at 110 without overlap.

Look for `Seq Scan` under a sort, or an index scan that already supplies the
order. A bitmap plan can use the index and still sort. Walk child nodes
before drawing conclusions. Read the root actual row count, rows removed
by the filter and local buffer hits. Local buffers belong to temporary
tables. Hits count accesses, including repeat visits. They do not measure
disk reads or distinct pages.

A scan costs roughly O(N). A selective B-tree lookup can cost O(log N + K)
for K matches plus heap access. Fetch a large fraction of the table and
sequential access can win. Indexes use space and add write work. Our six
pairs alternate which path goes first. Every measured query has a warm-up
that must equal the reference. `EXPLAIN ANALYZE` executes the query and adds
instrumentation. Keep planning and execution times separate. This experiment
excludes index construction, network round trips and client decoding.

### Exercise 1

If the scan takes 2 ms and the indexed plan takes 0.05 ms, what is the
speedup? Would you expect the entire pipeline to improve by that factor?
Check the [answers](solutions.md) after working it out.

## Spark lab

Use the [engine setup](../testing.md), export the pinned Delta jars and
run `make scale-check RUN_DIR=work/scale`. Each day has a separate approval.
Read [the publisher](../../scripts/scale_publish.py) first. Find the
publication timer and compare it to the timer that includes generation,
replay and checking. Explain why the second throughput is smaller.

Next run `make worker-loss RUN_DIR=work/loss`. Observe a failed attempt
and a successful retry of the same partition. Verify the replay totals
before interpreting the time. These exercises require a shared local
filesystem. [The drill](../../scripts/worker_loss.py) uses only disposable
workers launched by this application.

## From one event to one measured job

Review [Spark processes](phase_6.md) and [Gold](phase_2.md). A worker is
a service that can launch an executor. An executor runs tasks. A partition
is a piece of a dataset assigned to a task. One executor with one core
runs many partitions over time. More partitions than cores is normal.

1. [scale_publish.run](../../scripts/scale_publish.py) advances UTC
   midnight and the seed once per day. Each day's 100,000 events enter
   [publish](../../src/marketlake/pipeline.py) in a fresh directory.
   Each submission is replayed. Compare the publication metadata, then
   recalculate all financial rows using [check](../../scripts/audit_gold.py).
   That reader uses Python Decimal and DuckDB. A stable ID alone cannot
   detect a calculation that was consistently wrong.
2. [scale_query.inputs](../../scripts/scale_query.py) pins Silver versions
   and reads corresponding Gold files. In this controlled dataset every
   identity has one revision, no withdrawals and complete quote coverage.
   It is safe here to combine Silver and inner join the two Gold tables for
   comparison. With real gaps, an inner join silently loses minutes. With
   corrections, first resolve visible revisions across the full history.
3. The query labels I1 through I8 as HOT and leaves I9 and I10 separate.
   This artificial group makes many events compete for one partition.
   A label groups amounts for load testing. It does not turn different
   instruments into one security or define a tradable VWAP.
4. `trial` redistributes records by a hash of the label alone, then in
   another run by label and minute. Both keep all events of a given
   label-minute together. Capture `spark_partition_id()` immediately after
   repartitioning. Counting output groups would measure keys. To measure
   input work, sum each group's event count by partition. Retain zeros.
5. [summarize](../../scripts/scale_report.py) checks order, distinct runs,
   the Gold digest, executor work and row totals. Read [the tests](../../tests/test_scale.py)
   to see how a missing run, duplicated day and altered count are caught.

### Trace a minute

At 10:02, I1 trades two lots at 100.05 and I2 trades three at 100.10.
I1 also receives a quote. Both instruments carry the HOT label. Convert
to cents before multiplying. The three events contribute 3 to the count,
5 to lots, and 2 × 10,005 + 3 × 10,010 = 50,040 cents to notional.
The quote adds no trade value. Gold should show two trades and one
quote across those instruments. Moving a trade to 10:03 changes two
groups even when the whole day's totals stay constant. This is why the
test compares sorted tuples for all 43,200 keys, including time.

### Why balance and latency can move differently

The mean is 1,000,000 / 8 = 125,000 rows. Dividing the busiest partition
by this mean gives 800,000 / 125,000 = 6.4. With the minute included it
becomes 126,994 / 125,000 = 1.015952. This is a row-based measure of
imbalance. Cost per event can also vary.

A hash aggregation generally does O(N) work, with memory driven by
distinct keys per task. Here we force a shuffle of N rows. A local
combiner before the shuffle could reduce traffic in a different plan.
The driver collects K grouped rows and the validation step sorts them
in O(K log K). It never collects a million event objects in this query.
The publication path still validates bounded input on the driver. Its
independent oracle sorts trades and retains one day's data in memory.

For the minute layout, divide the [Mac](../results/phase-9-mac.json)
one-worker median by the two-worker median. 0.6439435 / 0.533841 ≈ 1.21.
Parallel efficiency relative to two one-core executors is about 60%.
Some work stays on the driver. Both executors share the same memory bus
and disk. The extra key also increased measured shuffle bytes. To decide
which layout to deploy, compare both at the **same worker count**. The
two-worker ranges overlap on the Mac. Compare this with the independent
[Linux run](../phase-9.md). Never pool timings from different machines.

### What a lost worker looks like

Read [worker_loss.run](../../scripts/worker_loss.py) alongside
[managed_standalone](../../src/marketlake/engine.py) and
[recovery_tasks](../../src/marketlake/standalone.py). The drill starts
two workers. Each has a single slot. Two distinct task markers mean both
workers are busy. Both wait until the driver deliberately stops one owned
worker process group and releases the barrier. The operating system
terminates that worker and its executor. Spark reschedules the lost work.

Find partition 1, attempt 0 on executor 1 in the [record](../results/phase-9-loss.json).
Attempt 1 completed on executor 0. The stage and partition stay the same.
The attempt and executor change. On a repeat, these IDs can differ.
Every partition produces its index, count, lots and cents. A fresh
execution must return exactly the same sorted tuples. Quantity repeats
every five events and price every eleven. Since these periods share no
factor, one 55-event cycle plus the remainder provides a small independent
oracle. This task has no writes. Retrying an external side effect would
need the [publication protocol](phase_7.md).

## Debugging and interview practice

* If the job stalls, inspect the two marker files and worker logs in
  `services`. Check the shared path and pinned Python environment first.
  Never signal a worker of another application. Re-run in a fresh directory.
* If times seem implausibly short, locate the action. Spark transformations
  are lazy. Timing the construction of a DataFrame misses execution. Our
  timer encloses `collect()`. If timestamps vary, retain all trials and
  separate warm-ups before comparing medians.
* If a query plan changes, inspect selectivity, statistics and the actual
  operators. Avoid forcing a planner choice merely to reproduce a number.
* Interview prompt — Can you claim a million-event atomic snapshot?
  Explain the unit of approval, how the query unites ten pinned snapshots,
  and what happens if a correction moves an event across days.
* Follow-up — Would the same result hold on separate machines? Explain the
  shared filesystem dependency, network shuffle, locality and retry timing.

## Exercises and self-check

2. What breaks if `part` comes from a random per-event salt and the result
   still groups by label, minute and partition? Describe a correct final step.
3. With eight partitions and counts [0, 0, 0, 0, 0, 10, 10, 60], calculate
   the maximum-to-mean ratio. How does ignoring empty partitions mislead?
4. A failed attempt writes a row to a database before disappearing. Why
   can't the observed Spark replay prove that row was written once?
5. Would a 0.4 s query with a different digest count as a win? Name two
   things to investigate before considering timing.

Check the [solutions](solutions.md). You are ready when you can trace a
quote, derive the skew ratio, identify the retried task, read the SQL
plan and distinguish total pipeline throughput from cached query speed.
