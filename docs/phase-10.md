# Phase 10 · MarketLake V1.0.0 release audit

## 1. Objective

Verify that a researcher can reproduce a market snapshot, recover after
interruption and inspect the claims made about performance. The approved
[zero-cost scope](specification.md) uses one-host Spark standalone and
PostgreSQL. The original Databricks and Snowflake checks retain their
own status in the [acceptance ledger](acceptance.md).

## 2. Functionality implemented

The release check links a standalone publication to the SQL reader and
compares the scheduled exercise against its own two-day reference.
It rejects missing cleanup, stale outputs, different IDs, incorrect
prices and incomplete task histories. The experiments use separate fixtures. A million synthetic events, the 100,000-event SQL exercise
and two public trading days are different inputs.

## 3. Files created or modified

| File | Responsibility | Change |
|---|---|---|
| [Verifier](../scripts/verify_v1.py) and [tests](../tests/test_verify_v1.py) | Validate related outputs | Compare code identity, typed table results, reader observations and ordered task records |
| [Makefile](../Makefile) and [workflow](../.github/workflows/ci.yml) | Reproduction | Add `verify-v1` and check each Linux job's live outputs |
| [Mac trials](results/phase-9-mac-queries.json) and [scale tests](../tests/test_scale.py) | Cross-host checks | Restore original trial records, verify all ten IDs and recalculate timings |
| [Local audit](results/phase-10-local.json), [measurements](results/phase-10-measurements.json) and [Linux receipt](results/phase-10-linux.json) | Evidence | Preserve separate environments and workload identities |
| [Lesson](learning/phase_10.md), [index](learning/README.md), [answers](learning/solutions.md) and [document checks](../scripts/check_docs.py) | Education | Complete the path from fixture to release |
| [README](../README.md), [architecture](architecture.md), [testing](testing.md) and [interview brief](interview/portfolio.md) | Demonstration | Document the working platform, measurements and limitations |
| [Version](../pyproject.toml), [status](../STATUS.md), [roadmap](../ROADMAP.md) and [ledger](acceptance.md) | Release | Record 1.0.0 and preserve pending hosted checks |

## 4. Important concepts

A file digest identifies bytes. A publication ID identifies versioned
logical history. A run ID identifies an attempt. Different runs can have
the same financial content and different timing or approval metadata.
Compare exact results before interpreting execution time. The committed
measurements retain both the reference and the environment.

## 5. Design decisions

Retain the bounded, single-writer design. Keep the lake and SQL approvals
independent. Serializing the PostgreSQL pointer protects the parent check,
but the database may trail the lake. The scheduled verifier checks that
both eventually agree. A blocking failure is preferable to unique-looking
but unverified rows. Keeping raw trials makes a slower result inspectable.

## 6. Implementation walkthrough

1. Validate immutable input and account for every physical record.
   Preserve accepted revisions, conflicts, quarantines and withdrawals.
2. Resolve visible revisions, compute deterministic minute and daily
   financial summaries and verify the immutable export.
3. Load a pinned approval into PostgreSQL. Reconcile the typed candidate
   before advancing the database pointer. Query from another connection.
4. Compare the SQL reader's five observations with the independent local
   trace. Verify worker recovery and database teardown.
5. In a separate Compose project, schedule two intervals, retry a lost
   commit response and reject stale quotes. Repair the failed interval,
   check parentage and verify the final SQL views. Remove the project and
   validate the receipt.

## 7. Execution instructions

Start in a new checkout. The quick exercise needs only Make and Python.

```sh
git clone https://github.com/harshikbenz/MarketLake.git
cd MarketLake
make demo test
```

For the full platform, follow [environment setup](testing.md) and keep
the virtual environment active. PostgreSQL server tools and Docker
Compose are required for the first command after the jar setup.
Each output directory must be new.

```sh
export MARKETLAKE_DELTA_JARS="$(bash scripts/delta_jars.sh)"
make verify-v1 RUN_DIR=work/verify-01
make scale-check RUN_DIR=work/scale-01
make public-fetch
make audit-local RUN_DIR=work/audit-01
```

Public fetch downloads the four pinned ZIP files and verifies them.
With the cache already populated, omit that command. The last command
runs offline against the cached dependencies and archives. See
[public units](research.md) and [the measured workloads](phase-9.md).

## 8. Example execution

An updated trade raises minute VWAP from 100.66666667 to 101.33333333.
Interrupting the export of a withdrawal leaves 101.33333333 visible.
Retrying completes the export at 102.00000000. The SQL failure after
commit instead leaves 102.00000000 visible immediately. The [lesson](learning/phase_10.md)
derives the five database observations.

The fresh Mac run produced publication `96cd81bcaf7a606b21ee52af245228f4`
in 25.89 s including generation and Spark startup. Python driver peak
RSS at approval was 607,387,648 bytes. This excludes the JVM.
The [Linux smoke run](results/phase-10-linux.json) produced the same
ID in 53.04 s. Its highest sampled process-tree RSS was 1,800,626,176
bytes at 250 ms intervals. Both observations fall within the original
five-minute target. The Linux sample was below 4 GB, but polling can
miss brief peaks and shared pages can be counted more than once.
The measurement covers the local Spark smoke run, excluding Docker
and the separate standalone exercise.

| Method | Timed calls in seconds | Median | Rebuilt days |
|---|---|---:|---:|
| Full | 14.780, 13.877, 15.046 | 14.780 | 2 |
| Incremental | 11.451, 12.678, 11.135 | 11.451 | 1 |

For 99,999 original rows plus one correction, the median fell by 22.5%.
Both paths produced the same logical output and the same publication ID
in all six calls. Timings exclude the incremental parent's creation and
copy. This small controlled comparison cannot predict the time for a
million-row correction. See [raw samples](results/phase-10-measurements.json).

## 9. Testing performed

| Test | Expected behaviour | Actual result | Status |
|---|---|---|---|
| Archived figures | Recalculate correction medians, public coverage and release IDs | [Evidence tests](../tests/test_release_evidence.py) agree with the reports | Passed |
| Fresh local reproduction | Every offline stage succeeds | Eight successful stages and matching logical hashes | Passed |
| Synthetic reference | Independent Decimal equality | 28,800 minutes, 20 daily bars, 28,800 quote summaries | Passed |
| Public archive replay | No incorrect or missing active minutes | 64,062 trades, 2,851 matches, 29 inactive minutes, zero discrepancies | Passed |
| Cross-host study | Same ten daily versions and grouped values | All IDs and the 43,200-row digest matched | Passed |
| Worker failure | Lost partition retries elsewhere | Eight recovered and eight replayed partitions | Passed |
| PostgreSQL | Same approved rows before and after retries | 57,620 rows reconciled, 2,880 feature rows checked, temporary database removed | Passed |
| Airflow | Stale day blocked until repair | Two approved versions, 2,880 minutes, two daily bars, 2,880 quote summaries and cleanup | Passed |
| Negative checks | Reject plausible but inconsistent receipts | Changed price, digest, ID, code, incomplete replay, missing failure and cleanup detected | Passed |

## 10. Acceptance gates and final audit

| Requirement | Implementation | Evidence | Status |
|---|---|---|---|
| LH-01, LH-A1 | Manifest bounds, physical ledger, typed quarantine | [Ingestion](../tests/delta_ingestion.py) | Verified |
| LH-02, LH-A2–A4 | Revision ranking, as-of visibility, OHLCV, spreads and instrument history | [Gold](../tests/gold_engine.py), [pinned reads](../tests/publications.py) | Verified |
| LH-03, P6–P7 | Standalone workers, curated exports, exact PostgreSQL candidate and SQL features | [Live Linux checks](results/phase-10-linux.json), [database tests](../tests/postgres_engine.py) | Verified for the revised core |
| LH-04, LH-A5–A6 | Rebuild parity, additive metadata, retries after Bronze, Silver, export, warehouse load and commit | [Evolution](../tests/test_temporal.py), [lake](../tests/publications.py), [SQL](../tests/postgres_engine.py) | Five core failure boundaries verified |
| LH-05, LH-A8, REAL | Clean checkout, pinned queries, coverage, measured recovery and archives | [Offline receipt](results/phase-10-local.json), [archive report](results/phase-4-public.json) | Verified |
| P8–P9 | Airflow, containers, worker loss, skew, SQL plans and scale | [Schedule](phase-8.md), [study](phase-9.md), [full Linux run](https://github.com/harshikbenz/MarketLake/actions/runs/50719439446) | Verified |
| P10 and EDU | Reproduction, teardown, eleven lessons, exercises, interview and claim review | [Runbook](testing.md), [lessons](learning/README.md), [portfolio](interview/portfolio.md) | Verified |
| P3-O | Local execution of provider job body and simulated warehouse protocol | [Adapter checks](phase-3.md) | Verified offline |
| Hosted parts of LH-A6, LH-A7 and LH-A9 | Provider staging, live reconciliation, recovery, usage and cleanup | [Provider runbook](cloud.md) | Optional, unverified |

## 11. Bugs and fixes

The earlier Mac disconnection left an older checkout with unpublished
trial files. After comparing each changed file, the Mac copy was preserved,
the branch advanced to the verified remote revision and the original
measurements were added under distinct names. Both sets now have automated
checks. The release review also found that separate jobs could each report
success without comparing their output to a pinned external reference.
The new checks reject that mismatch. The learning index now includes
the previously missing Phase 9 coverage row.

## 12. Learning documentation

Begin with [the four-event lesson](learning/phase_0.md), follow the
[phase index](learning/README.md), and finish with the [release exercises](learning/phase_10.md)
and [answers](learning/solutions.md). Use the [interview bank](interview/README.md)
to explain the different failure points, then rehearse the
[five-minute walkthrough](interview/portfolio.md#five-minute-technical-walkthrough).
The document checker requires the phase lessons and resolves local links.

## 13. Remaining limitations

The Mac reused pinned dependencies and cached public inputs in a fresh
clone. Linux installed the locked environment in CI and ran the database
and Docker checks separately. The Mac lacked Docker and could not create
PostgreSQL shared memory. The combined local Make target was checked for
command expansion. Its individual paths ran across the Linux jobs.

Scale is bounded by host resources and driver validation. No multi-host
availability, live exchange ingestion, trading performance or hosted
warehouse execution is claimed. The synthetic schedule checks feed-level
freshness. It cannot detect every missing symbol or silent minute.

## 14. GitHub status

The [clean source revision](https://github.com/harshikbenz/MarketLake/commit/3dabb6460ac5bc347b5d54aaf44e279be25600a1)
produced the local receipt. The [release gate commit](https://github.com/harshikbenz/MarketLake/commit/825d6dd12c8dee9be9448349ee00dbf2daf6b2bd)
added the checks without changing the application package, schemas, SQL
or benchmark sources. Rechecking the retained local artifacts produced an identical receipt.
The gate commit passed the two Python jobs, engine and orchestration. See [Linux verification](https://github.com/harshikbenz/MarketLake/actions/runs/50724456723)
and [release history](https://github.com/harshikbenz/MarketLake/commits/main/docs/phase-10.md).
Routine pushes skip the separate million-event job. It is available by
manual dispatch.

## 15. Next phase

V1 ends here. The proposed V2 adds a feature registry and research API.
V3 adds streaming and alternative bars. Both remain [future work](../ROADMAP.md).
