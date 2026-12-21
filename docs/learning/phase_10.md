# Phase 10 · Can someone else trust the release?

## Start with the reader

Imagine a researcher who ran a study yesterday. A correction changes
yesterday's price. A database retry then times out. Which price was visible
to the study, and how would you prove it? Your answer needs the historical
publication, the reader's observation time and evidence of what committed.

Work through [revisions](phase_2.md), [SQL transactions](phase_7.md) and
[the scheduler](phase_8.md) first. Know how to read a Python dictionary,
a primary key and a test assertion. Start with `make demo test`. No Spark
installation is needed for those two targets. Then read one
[recovery trace](../results/phase-5-recovery.json) before opening the code.

## Three different identities

| Question | Identity | What can vary |
|---|---|---|
| Did I receive these exact bytes? | Manifest and file digests | Different line order changes file identity |
| Did I publish the same logical history? | Publication ID over sorted revision fingerprints and transformation inputs | Run time and physical file layout can differ |
| Did a separate execution attempt happen? | Attempt ID in the ledger | Every retry has a new attempt even if the visible output stays fixed |

A logical ID deliberately excludes first-observation clocks. For a
historical knowledge query retain the applicable receipt and ingestion
cutoffs, approval metadata and actual export too. The ID alone cannot tell
you when a researcher could first see it. A pinned output is useful only
when the reader also knows which version was available at decision time.

## Trace one correction across two failure boundaries

Start with 10 lots at 100 and 20 at 101. The ratio of total notional
to total volume is 3,020 / 30 = 100.66666667. Correcting the first price
to 102 adds 20 to notional. The corrected VWAP is 3,040 / 30 =
101.33333333. Withdraw the second trade. The remaining 1,020 / 10
is 102.00000000. Round once after adding. Give the versions names A, B, C.

| Step in the database exercise | What committed | Price read by a second connection |
|---|---|---:|
| First publish | A | 100.66666667 |
| B fails after loading, inside the transaction | A stays active | 100.66666667 |
| B retries successfully | B | 101.33333333 |
| C commits and its acknowledgement is lost | C | 102.00000000 |
| C is submitted again | C stays active | 102.00000000 |

Now inspect the [local demo](../../scripts/recovery_demo.py). Its failure
happens **before** the C export is complete. B is still visible there.
Each exercise has its own failure point. The database should read A, A,
B, C, C. The local trace contains A, A, B, B, C, A, A, C including the
pinned read, rollback and restoration. This explains why `engine` selects
positions 0, 0, 2, 4, 4 when building expected SQL prices from the local
trace. Simply comparing the first five elements would reject correct code.

## Read the release gate in order

1. Open [the Makefile](../../Makefile). Follow `verify-v1`. Separate
   worker services use shared absolute paths. The database exercise
   consumes the approved Spark output and three-version recovery example.
   The Airflow exercise builds a separate two-day fixture.
2. Inspect [cluster_check](../../scripts/cluster_check.py). Registration
   alone cannot prove useful work. Require actual publication tasks on
   both executors, independent decimal checks and matching logical rows.
3. Follow [test_history and test_scale](../../tests/postgres_engine.py).
   The former observes transactions through a separate connection.
   The latter checks every SQL feature row for one instrument and a
   deliberately missing minute. A rolling window needs five consecutive
   returns, so it needs six adjacent closes.
4. Open [verify_v1](../../scripts/verify_v1.py). `engine` joins the
   evidence by publication ID and compares each table to its own
   reference. Never compare a DuckDB logical hash directly to a PostgreSQL
   digest when the two encodings select different columns or order them
   differently. The underlying publisher compares typed values first.
5. `schedule` checks both approved IDs, row counts, outcomes and the
   ordered task history. `trace` keeps the input and output tokens and
   the rejection reason. It ignores timestamps and allows a different
   nonnegative publication age. The [live drill](../../scripts/airflow_drill.py)
   separately checks attempt numbers, parentage and the database.
6. Read [the counterexamples](../../tests/test_verify_v1.py). Change the
   price after commit, keep the count and corrupt one digest, or remove
   the stale alert. Predict which check fails. Run them in isolation.

```sh
PYTHONPATH=src python3 -m unittest discover -s tests -p test_verify_v1.py -v
```

For a complete run see [verification](../testing.md). The successful
commands print `V1_VERIFIED engine` and `V1_VERIFIED schedule`. A saved
report can be checked again after an experiment. A fresh run also tests
startup, dependency availability and side effects.

## Complexity and measurement

Let N be input events, K the number of output rows and T the number of
task notices. Hashing file contents reads each byte. The identity pass
sorts N revision tokens, typically O(N log N). Sorting the independent
output comparison costs O(K log K) with O(K) driver memory for the
bounded comparison. Comparing task traces costs O(T) time and space.
A compact receipt is cheap to read because the expensive independent
checks happened when it was created. It cannot prove what was never tested.

For the scale study distinguish three denominators. Ten daily calls
published a million events. The replay adds submissions without adding
unique events. Forty query actions reuse that input. An independent
second host confirms reproducibility. None of those repetitions adds
new market history. For a latency comparison hold the input, worker
count and cache conditions fixed. Read [the raw measurements](../phase-9.md).

## Diagnose a failure

* **Different publication ID** — compare the batch list, revision winners,
  catalog and transform definitions before looking at timing.
* **Matching count but wrong values** — pin the same version, compare keys
  in both directions and inspect one differing typed row. Check lot units,
  decimal scale and cutoff inclusivity.
* **Failure after commit** — read the current pointer and the candidate's
  stored rows before retrying. A timeout alone cannot distinguish a
  rollback from a lost response.
* **Missing cleanup** — inspect the recorded Compose project name and
  labelled resources. Avoid global pruning. Use a fresh output root on
  each retry so evidence from different runs cannot mix.

## Interview and practice

An interviewer might ask why two green jobs can still disagree. One can
check a prior snapshot and the other a corrected snapshot. Both can be
internally valid. Pin the ID at the boundary and verify the reader.
A follow-up is whether two databases can safely change readers at the
same instant. These independent commits can leave a temporary lag. A
consumer requiring one consistent view needs a published version that
both sides have confirmed.

1. An old minute has volume 30, notional 3,040. A bug adds one lot at
   102 and removes one at 101. Which checks detect the problem?
2. A failed task rewrites the same economic facts with a new attempt ID.
   Which identities should change?
3. A run has all final rows but the stale input never produced an alert.
   Should it pass the schedule exercise? Explain why.
4. A quote and bar are present but the approved snapshot appears two
   minutes after bar close. When can a researcher use the SQL feature?
5. Explain why 40 successful queries do not establish live trading latency.

Use the [answers](solutions.md) after working through the questions.
Before moving on, reproduce the three prices without code, point to the
two commit boundaries, identify each benchmark denominator, and give the
[portfolio walkthrough](../interview/portfolio.md) without claiming a
multi-host cluster or a hosted deployment.
