# Phase 6 · Spark standalone

## 1. Objective

Verify real executor work and identical financial results with one or two
worker processes on one laptop. Keep the original local reference mode.

## 2. Functionality

A short-lived standalone cluster binds to loopback, accepts a bounded
100,000-event workload, publishes three curated tables, checks them and
shuts down. Only a verified run writes `verified.json`.

## 3. Files

| File | Responsibility and change |
|---|---|
| [Standalone](../src/marketlake/standalone.py) | Start and stop owned services, read task history |
| [Engine](../src/marketlake/engine.py) | Configure single-host executors and share Delta and Python paths |
| [Runner](../scripts/cluster_check.py) | Reuse the existing publisher and oracle, compare with Phase 5 |
| [Tests](../tests/test_standalone.py), [workflow](../.github/workflows/ci.yml), [Make](../Makefile) | Reject incomplete evidence and run the two-worker workload in Linux CI |
| [Specification](specification.md), [roadmap](../ROADMAP.md), [ledger](acceptance.md) | Record the agreed zero-cost scope and preserve separate cloud status |

## 4. Concepts

Processes, partitions, tasks, job groups, executors, shuffles and speedup.

## 5. Design

Each worker has one core and 1,024 MiB available to Spark. Each executor
requests one core and 768 MiB. The launcher allows one or two workers.
Both cases use four default partitions and two configured SQL shuffle
partitions. One trusted host supplies the same files to both workers.

## 6. Walkthrough

Generate the pinned manifest. Start a master and register workers.
Publish under the smoke job group and replay twice. Verify using the raw
event oracle, persisted panel and stored schemas and hashes. Stop Spark and
its services. Check task successes per executor and the end of the event log.

## 7. Reproduce

Use [the environment setup](testing.md) and fresh directories. The initial
dependency setup needs network access. All processing stays local.

```sh
export MARKETLAKE_DELTA_JARS="$(bash scripts/delta_jars.sh)"
make check
make cluster-check WORKERS=2 RUN_DIR=work/standalone-two
make cluster-check WORKERS=1 RUN_DIR=work/standalone-one
```

## 8. Observed output

| Run order and receipt | Executor task counts | First publication |
|---|---|---:|
| [Two workers](results/phase-6-two.json) | 71 and 80 | 46.220 s |
| [One worker](results/phase-6-one.json) | 151 | 42.777 s |

The second configuration completed sooner in this pair. The timer covers
the first publish call after session creation. No repeatability or scaling
claim follows. See the [lesson](learning/phase_6.md) for interpretation.

## 9. Verification

| Check | Expected | Observed |
|---|---|---|
| Work distribution | All requested executors contribute | Pass, 151 successful publication tasks in each run |
| Independent raw reduction | Match all minute, daily and quote rows | Pass, 28,800 + 20 + 28,800 |
| Historical panel | Empty before approval, 20 rows at approval | Pass |
| Replay | Three submissions leave one identical approval | Pass |
| Phase 5 comparison | Same ID, schemas and logical digests | Pass, `96cd81bcaf7a606b21ee52af245228f4` |
| Negative and parser checks | Reject idle executors, incomplete history and partial startup | Five tests passed including positive case |

## 10. Acceptance

P6 and the local Phase 6 learning gate passed. [Remaining gates](acceptance.md)
cover the database, orchestration, scale and final verification.

## 11. Bugs and fixes

The first attempt exhausted task retries during a Gold write. The innermost
exception was a missing `marketlake` import in the Python UDF. Workers
start in a scratch directory. Supply an absolute source path for executor
Python processes. Both clean reruns completed. A sandboxed process-list
probe emitted a warning during Spark setup without blocking task execution.

## 12. Learning

[Lesson, five exercises and interview check](learning/phase_6.md) and
[answers](learning/solutions.md). The task counts and arithmetic use the
retained run records.

## 13. Limits

Single host, shared disk, one writer, bounded driver input, one timing
per configuration. This check has no worker-loss injection. Service logs
and raw data stay in ignored run directories.

## 14. GitHub

[Commit c3a01a6](https://github.com/harshikbenz/MarketLake/commit/c3a01a6)
passed [all three jobs](https://github.com/harshikbenz/MarketLake/actions/runs/50643453628).
Linux assigned 60 and 83 successful publication tasks. The output hashes
matched even though the physical task counts differed.

The [CLI exercise](testing.md) reuses the service manager in the normal
ingestion, publication and backfill commands. A second local experiment
published three consecutive versions from separate two-worker sessions.
The observed VWAPs were 100.66666667, 101.33333333 and 102.00000000.
A one-worker backfill of 1 January 2025 recorded `UNCHANGED`. All three
approved versions remained readable. An additional test rejects ambiguous
command-line configurations before any launch. The separate ingestion command
accepted both initial trades with zero duplicates, conflicts and invalid rows.

The [shared launcher rerun](results/phase-6-cli.json) preserved the logical
output, schemas and publication ID. Two workers took 35.347 seconds and one
took 30.824 seconds. This was a second development run with revised startup
code, again in two-worker-first order. Neither pair provides evidence for
a speedup. The Phase 9 benchmark should alternate the order and retain
both cold and warm measurements.

## 15. Next

Publish verified Parquet data into PostgreSQL. Reconcile every value before
exposing a new snapshot and test recovery on both sides of the commit.
