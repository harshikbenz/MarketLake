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
