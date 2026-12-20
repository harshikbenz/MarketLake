# Phase 6 · How do we know both workers did useful work?

## Start with a prediction

You have a laptop, a 100,000-event batch and two Spark workers. Will it run
twice as fast? Will the financial averages change? Start with [Phase 5](phase_5.md)
and the [verified one-worker result](../results/phase-6-one.json).
You need Python functions, file paths and SQL GROUP BY. The goal is to
explain both the result and the limits of this experiment.

## 1. Follow the processes

A process has its own address space and working directory. Threads within a
process share memory. The old `local[2]` setting gives Spark two task threads.
In standalone mode the driver prepares work, the master assigns resources,
and worker services start executor JVMs. A JVM runs Java and Scala code.
Executors can also launch Python processes for Python functions. Both
workers in this exercise share a computer, disk and source checkout.

```mermaid
flowchart TD
    A[Python driver] --> B[Standalone master]
    B --> C[Worker 0]
    B --> D[Worker 1]
    C --> E[Executor JVM]
    D --> F[Executor JVM]
    A -->|Tasks| E
    A -->|Tasks| F
    E --> G[Shared Delta tables]
    F --> G
```

Read [cluster](../../src/marketlake/standalone.py) first. Each worker has
one core. Each executor requests one core and 768 MiB. Two executors cannot
fit on the same worker. The driver requests at most one core per worker.
The launcher waits for registration, then hands the master address to
[standalone_session](../../src/marketlake/engine.py). Each service runs in
its own process group. The context manager unwinds in reverse order even
when the user code raises. The driver still controls approval under one lock.

## 2. Trace a minute

Imagine partition A receives 10 lots at 100 and partition B receives 20 at
101 for the same instrument and minute. A grouped calculation needs both.
The local partial sums are (1,000, 10) and (2,020, 20). A shuffle moves
intermediate values to the partition responsible for their shared key.
Add the components, then divide once. VWAP = 3,020 / 30 = 100.66666667.
Averaging the two prices gives 100.5 and loses the difference in size.
This illustrative pair comes from the [fixture](../../fixtures/events.jsonl).
The cluster run uses the larger seeded workload.

Spark breaks a job into stages at shuffle boundaries. A task handles one
partition of a stage. Aggregation can scan n rows in roughly O(n) work before
network or disk costs. A sort can add O(n log n) comparisons. A popular key
can leave one partition with most of the work. MarketLake also sorts the
logical revision digests and writes each small export through a single
partition. The initial data validation still runs on the driver. Adding
workers cannot parallelize all those steps.

## 3. Verify the work

From the [prepared environment](../testing.md) use new output directories.

```sh
export MARKETLAKE_DELTA_JARS="$(bash scripts/delta_jars.sh)"
make cluster-check WORKERS=1 RUN_DIR=work/learn-one
make cluster-check WORKERS=2 RUN_DIR=work/learn-two
cat work/learn-two/verified.json
```

Read [the runner](../../scripts/cluster_check.py), then [smoke](../../scripts/measure.py).
It calls the real publisher, replays the input twice, checks the independent
[financial reduction](../../scripts/audit_gold.py) and inspects the panel just
before and at approval. Compare the schemas and hashes with the Phase 5
baseline. A Parquet file can differ in its metadata while representing the
same ordered logical rows.

Open `services/master.log`. Find the two executor launch lines and their
distinct worker IDs. Then find `SparkListenerJobStart` records for the
`smoke` job group in the event file. The parser tracks their stages, counts
only successful task completions and requires an application end. Extra
verification jobs have their own group. A registered executor can remain
idle. A failed task can move to a different executor. Neither counts as
proof of work for the original executor.

The [two-worker receipt](../results/phase-6-two.json) attributes 71 and 80
successful tasks to different executors. Their shuffle writes total
42,647,764 bytes. These physical counters include intermediate work.
They cannot tell us the number of unique trades. The raw-event oracle
supplies that number, 50,000, plus 50,000 quotes.

## 4. Interpret the stopwatch

Speedup S(p) = T(1) / T(p). Efficiency = S(p) / p. The one-worker observation
took 42.777 s and the two-worker observation took 46.220 s. The observed
ratio is about 0.93 and efficiency about 46%. Timing starts after session
creation and ends at approval. It can include lazy executor initialization.
The two-worker run came first. One sample per configuration leaves JVM
warmup, scheduling, disk caches and background work uncontrolled. We can
demonstrate parity. A scaling claim needs repeated, balanced trials.

## 5. Debug the first real failure

Our first cluster run failed while writing Gold. The last error mentioned
a file write. Deeper in the stack a Python worker could not import
`marketlake`. Look at [ratio](../../src/marketlake/gold.py) and the executor
classpath in the session builder. Relative `src` resolved from each executor's
scratch directory. The fix supplies the absolute project source directory
to executor Python and the pinned Delta jars to each JVM. On multiple
hosts we would need package distribution and shared storage.

If startup fails, inspect the master and worker logs. For a failed task,
inspect `services/scratch-*/app-*/*/stderr`. The [regression tests](../../tests/test_standalone.py)
also reject missing workers, unrelated stages, incomplete logs and startup
failures. Never promote a partial result by manually creating a receipt.

## Exercises and interview check

1. Why might two registered workers produce tasks on only one executor?
2. Recompute VWAP after correcting the first price to 102.
3. What if executor 1 finishes only a verification job?
4. If 25% of execution is serial, what is the ideal two-worker speedup?
5. Which path assumptions break when moving worker 1 to a second machine?

[Worked answers](solutions.md). Before moving on, explain to an interviewer
how the master and driver differ, how you proved process participation and
why a correct two-worker run may finish later. Point to the precise evidence
you would still need to claim recovery from worker loss.

## Transfer the experiment to a new batch

Try [the CLI exercise](../testing.md). Both the reference runner and
[the CLI](../../src/marketlake/cli.py) call `managed_standalone`, a context
manager. Follow its entry and exit in [engine.py](../../src/marketlake/engine.py).
It sets the Python executable and event log path, waits for the master
and workers, and hands the Spark session to the caller. An exception
inside the caller unwinds the context, stops the JVM services and restores
the previous environment. The CLI uses an ExitStack to keep both local
and standalone cleanup on the same execution path.

The first manifest creates an approved root. The next two share that root,
so each can see older revisions. Change only the service log directory.
Using a new lake for each call would isolate the corrections from the
originals. Predict the result of resubmitting the last batch, then inspect
the active ID and the number of approved versions.
