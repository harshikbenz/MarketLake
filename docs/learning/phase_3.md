# Phase 3 · When can a researcher trust the new price?

Prerequisites are the [Gold lesson](phase_2.md), Python tuples and basic
`SELECT` statements. By the end you should be able to decide which price a
reader sees when a transfer fails, and prove whether a retry added duplicates.

## 1. Start with a failure

Imagine a dashboard that shows the latest minute volume beside daily volume.
At noon a corrected trade reaches the warehouse. If the application replaces
the minute table immediately and then disconnects, it can show a minute of
30 lots next to a whole day of 10. Both queries succeeded. Together they
describe an impossible day.

Give every export a publication ID. Store complete versions and keep one row
that names the active ID. A **view** is a stored query. Here the current
minute view joins the minute table to this control row on publication ID.
The daily and quote views do the same. The publisher changes one row only
after comparing all three tables. Readers running several queries should
capture the ID once, since the pointer can move between statements.

## 2. Work the numbers before reading the code

Use the [four input records](../../fixtures/events.jsonl) and just one day.
The first two are original trades. The second pair corrects the price of T1
and withdraws T2. The original version stays available under its own ID.

| Source history | Winning trades | Lots | Notional | VWAP |
|---|---|---:|---:|---:|
| T1 and T2 | 10 at 100 and 20 at 101 | 30 | 3,020 | 100.66666667 |
| Plus revised T1 | 10 at 102 and 20 at 101 | 30 | 3,040 | 101.33333333 |
| Plus T2 withdrawal | 10 at 102 | 10 | 1,020 | 102.00000000 |

VWAP is total notional divided by total lots, rounded once. In the local
job test, both correction records arrive in the same second batch. The middle
row explains the arithmetic. The job exports only the final state. There is
one minute row, one daily row, one active minute and zero quote rows. The
quote file must exist even with zero rows. A missing file cannot tell us
whether the feed had zero quotes or the export failed.

## 3. Read the pipeline in execution order

1. [Job template](../../jobs/databricks/job.json) supplies a run ID to
   [smoke.execute](../../jobs/databricks/smoke.py). It verifies the input
   manifests, rejects repeated batch IDs and checks the row cap before writing.
   It uses the same `process_batch`, `current`, `with_symbols` and `aggregate`
   functions as the local pipeline. A new run rebuilds from the supplied history.
2. `write_gold` and `export_table` in [snapshots](../../src/marketlake/snapshots.py)
   write each version and extract Parquet. The job checks daily totals and
   emits a hash of a manifest listing the three files. A trusted job log
   supplies that hash. Someone who could rewrite both a file and its nearby
   manifest could otherwise supply a matching checksum for altered data.
3. [download_bundle](../../scripts/download_bundle.py) checks the profile host
   and downloads exactly four files. [bridge.bundle](../../src/marketlake/bridge.py)
   checks the manifest schema, IDs, bytes, row limit, column names and counts.
   DuckDB reads columns in the explicit `COLUMNS` order.
4. [cloud_smoke](../../scripts/cloud_smoke.py) either compares a second local
   reader or calls [warehouse.load](../../src/marketlake/warehouse.py).
   [Setup](../../sql/snowflake/setup.sql) prepares the shared metadata and
   stage. A **stage** holds files. `PUT` uploads one Parquet file.
   [COPY](../../sql/snowflake/copy.sql) decodes it into a temporary SQL table
   private to the session. A retry can reuse a staged object, so the loader
   forces a fresh copy and checks the result before comparing values.
5. `publish_candidate` checks the parent, compares staged values and inserts
   all three tables under one transaction. A transaction groups writes for
   commit or rollback. [publish.sql](../../sql/snowflake/publish.sql) changes
   the pointer only when the stored parent still matches. Exactly one row
   must change. Setup and file transfer happen outside this transaction.

## 4. What does an exact comparison buy us?

Two prices of 100 and 102 have the same sum as 99 and 103. Row counts,
totals and averages all match. A researcher looking at either minute sees
a different price. Check each key and value.

`encoded` builds a key from venue, stable instrument and minute or day.
It rejects duplicate keys, mixed IDs and floats. `Decimal("102.0")` and
`Decimal("102.00000000")` yield the same eight-place text. An extra nonzero
ninth decimal fails instead of getting rounded away. Volumes stay integers.
The code serializes each row as a JSON array followed by a newline, then
sorts these bytes so different return orders agree. `reconcile` compares
both lists before reporting the SHA-256 fingerprint of each table.

For n bounded-width rows the sort takes O(n log n) time. The row lists,
key set and encoded bytes use O(n) memory on the client. This makes the
method practical for the small trial. For millions of rows, partition by
day, record counts and hashes and inspect differing partitions in detail.
Measure memory before raising any cap.

## 5. Trace a lost acknowledgement

Suppose the active ID is A and the candidate B declares A as its parent.
Trace the following pseudocode while reading `publish_candidate`.

```text
read the single active row
if active is B
    verify B's manifest hash and compare every stored row
    return without inserting
require active is A
compare temporary tables with the verified files
require B has no existing serving rows
begin transaction
    insert the three sets of rows for B
    compare the inserted rows again
    set active to B only where active still equals A
    require exactly one changed row
commit or roll back the transaction
```

A failure after loading leaves A active. The next session can reload the
temporary tables. A failure just after commit leaves B active even though
the client saw an error. Retrying the identical bundle follows the first
branch. It verifies B and performs zero additional inserts. If a third
publication C already won, B is stale. Stop and inspect the chain.

The initial parent is SQL NULL. Ordinary equality with NULL evaluates to
unknown. The conditional update uses `EQUAL_NULL` to handle the first
publication. A single publisher is still required, particularly during
first-time creation of the control row.

## 6. Run and debug

```sh
make cloud-plan
PYTHONPATH=src python3 -m unittest discover -s tests -p test_bridge.py -v
# With the local Spark environment installed
make bridge-test
```

Open the [session simulation](../../tests/test_bridge.py). In `test_lost_ack`,
count the calls. Staging runs twice, the three table inserts run once each
and the successful retry performs no inserts. The fake session knows only
a few operations. It cannot validate Snowflake syntax or isolation. The
[local job test](../../tests/bridge_engine.py) runs Spark and Delta, then
compares DuckDB and PyArrow. Follow the [runbook](../cloud.md) to reproduce
the [larger comparison](../results/phase-3-bridge.json).

| Symptom | First investigation |
|---|---|
| Checksum mismatch | Compare the receipt with the manifest before checking each file. Preserve both copies. |
| Same counts, one missing and one unexpected row | Compare one key's decimal values, scale and column order. |
| Conditional approval failed | Inspect the active ID and control row count. Check for a second writer. |
| Timeout after commit | Read the pointer and hash before deciding to retry. |

## 7. Exercises and checkpoint

1. For the first two trades, change the prices to 102 and 100. Which aggregate checks still pass? Which fields expose the error?
2. Explain why a retry cannot safely skip the exact comparison when PUT skips a file.
3. B has committed and the client timed out. Predict the insert count on retry. What if B's manifest changed?
4. A researcher reads current minutes, then B replaces A, then the researcher reads current daily bars. How can the researcher guarantee consistent results?

Try these before the [answers](solutions.md) and [interview practice](../interview/README.md).
You are ready to move on when you can draw the transaction boundary, explain
the two failure outcomes and name the real cloud checks still missing from
the [acceptance ledger](../acceptance.md).
