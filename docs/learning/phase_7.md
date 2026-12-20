# Phase 7 · Which price can the SQL reader see?

You need [immutable publications](phase_5.md), SELECT, joins and Python
exceptions. Start with a corrected minute worth 3,040 across 30 lots.
Suppose the warehouse is loading the next version, which withdraws a trade.
When exactly should a research query change from 101.33333333 to 102?

## 1. Separate historical rows from the active selection

Read the [schema](../../sql/postgres/schema.sql). One row in `publications`
represents one accepted snapshot. One minute bar has the key

```text
(publication_id, venue, instrument_id, minute_bucket)
```

Including the version permits old and new prices for the same minute to
coexist. The primary key rejects an extra copy in a version and creates
a B-tree index. The first three columns support equality filters and the
last supports an ordered range. A researcher searching all instruments
for one minute has a different access pattern. Inspect the plan before
choosing another index. Indexes cost extra storage and write work.

The `active` table has one Boolean key constrained to true, so it can hold
at most one row. Initialization inserts that row. A missing pointer is an
error. The three current views join on its publication ID. For several
queries that must agree, read one explicit ID and bind it in all queries
or use one repeatable-read transaction. Two separate statements at the
default read-committed isolation can see different commits.

## 2. Walk through the transaction

Follow [publish_postgres](../../src/marketlake/postgres.py) from top to bottom.

1. Verify the selected lake approval, manifest hash, export hashes and
   exact schema. Use the [bridge](../../src/marketlake/bridge.py) to read
   typed values. Decimal prices must survive the trip without a float cast.
2. Lock the singleton row with `FOR UPDATE` so two publishers cannot both
   proceed from the same observed parent. The active ID must either match
   the parent or be the exact candidate on a retry.
3. Insert history and copy each table through the PostgreSQL client. Explicit
   column lists protect against physical column reordering. A retry reads
   the stored rows again and skips insertion.
4. Read back the candidate inside the transaction. Reconcile every typed
   value with the source and reject duplicate keys. Update the pointer
   conditionally. Commit makes the changes visible together.
5. A lost acknowledgement can happen after commit. On retry the manifest,
   parent, time and rows must still agree. Reject a stale parent, even if
   the old snapshot once passed all checks.

A second connection in the [integration test](../../tests/postgres_engine.py)
checks the following sequence.

| Attempt | Durable history | Current VWAP |
|---|---|---:|
| A loads | A | 100.66666667 |
| B fails after copying rows | A | 100.66666667 |
| B succeeds | A, B | 101.33333333 |
| C commits, then the response is lost | A, B, C | 102.00000000 |
| C is retried | A, B, C | 102.00000000 |

A failed load is rolled back before the test reader queries it. This test
injects exceptions, and cannot demonstrate survival of a host or disk
failure. Publication spans two systems with separate commits. It is possible
for the lake to be ahead of PostgreSQL. Resume in parent order.

The COPY phase is linear in the number of values, with additional index
maintenance. Comparing sorted canonical rows costs O(n log n) time and
O(n) client memory. The current limit is 100,000 **export rows** across the
three tables. It differs from the lake's event limit. A larger warehouse
needs bounded partition reads and reconciliation.

## 3. Derive financial features

The view uses LAG within a publication, venue and instrument. A one-minute
simple return is (current close − previous close) / previous close. Without
an immediately preceding minute, the result is NULL. A missing return
and a zero return carry different information.

Try closing prices 100, 110, 99, 99, 99, 99. They yield five returns
0.10, −0.10, 0, 0 and 0. Their mean is zero. Sample variance is
(0.01 + 0.01) / (5 − 1) = 0.005 and sample volatility is about 0.07071068.
The value is unannualized. The SQL window looks at the current return and
four preceding rows. COUNT must see five non-null values. The contiguity
test on each return prevents a gap from masquerading as a five-minute
window. A left join retains trades with no quote. Their spread is NULL.

The earliest usable time is the later of the minute close and the pinned
lake approval. This is a lake research cutoff. PostgreSQL may have committed
later. The view alone does not filter future rows. Always supply the cutoff
and a pinned ID when reconstructing a historical research panel.

```sql
SELECT minute_bucket, simple_return, volatility_5m, mean_spread
FROM marketlake_lab.financial_features
WHERE publication_id = $1 AND venue = $2 AND instrument_id = $3
  AND known_at_ns <= $4
ORDER BY minute_bucket;
```

The placeholders refer to bound values in a prepared statement. The
[Python test](../../tests/postgres_engine.py) uses psycopg's parameter syntax.
Use the [run instructions](../phase-7.md) for the complete exercise.

## 4. Debug and defend

Read the innermost error first. A missing PostgreSQL binary or failure
during initdb occurs before SQL execution. A parent mismatch means the
warehouse and lake histories need comparison. A row mismatch means the
active version requires investigation. Retain the conflicting evidence.
Retries must never overwrite evidence to make a test pass.

For the index experiment locate the plan node, actual rows, buffer hits
and execution time in the receipt. The [recorded plan](../results/phase-7-postgres.json) shows a forward
scan of the primary-key index. The engine used equality on publication,
venue and instrument, then scanned minute keys from 28928160 inclusive
to 28928170 exclusive. It predicted and returned ten rows. PostgreSQL may choose different plans across machines. A single
plan supports an access-path explanation. To measure improvement compare
equivalent results under both layouts with repeated trials.

## Exercises and interview questions

1. What breaks if the key omits the publication ID?
2. Why is a second connection important in the failure exercise?
3. Can you retry from A directly to C when B is C's parent?
4. A 10:05 close is missing. What is the earliest new five-return window
   if all minutes from 10:06 onward are present?
5. What goes wrong if you filter to a new trading day before computing LAG
   on a continuously trading instrument?

[Answers](solutions.md). For an interview, explain the difference between a
transaction rollback and a lost response. Show the exact line where the
pointer changes and describe what a reader sees on each side of commit.
