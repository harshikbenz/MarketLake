# Phase 0 · What was knowable at 10:00:21?

A researcher downloads yesterday's trades twice. The same minute has two different
average prices. Before debugging the formula, ask which revisions were available
on each download. This lesson builds a tiny model you can run before touching Spark.

## 1. One event, several records

A trade is a completed exchange of quantity at a price. A quote expresses buying
and selling interest. Adding quote sizes to executed volume would count trades
that never happened. A correction replaces an economic fact. A retraction is an
explicit instruction to remove it from the visible set. Its record stays in history.

Open [events.jsonl](../../fixtures/events.jsonl). JSON Lines stores one object per
line. The four rows describe only **two** logical trades. All times below are UTC
on 1 January 2025. To read the integers, subtract 1735725600000000000 (10:00:00)
and divide by one billion. For example the correction was received 70 seconds later.

| ID | Revision | Event | Received | Operation | Quantity × price |
|---|---|---|---|---|---|
| T1 | 0 | 10:00:10 | 10:00:11 | Upsert | 10 × 100 |
| T2 | 0 | 10:00:20 | 10:00:21 | Upsert | 20 × 101 |
| T1 | 1 | 10:00:10 | 10:01:10 | Upsert | 10 × 102 |
| T2 | 1 | 10:00:20 | 10:01:20 | Retract | none |

Event time assigns the minute. Integer floor division by 60,000,000,000 maps a
nanosecond to a unique minute, including the exact left edge. Receipt determines
the collector's knowledge. Ingestion adds another constraint. If the collector
receives T1's correction at 10:01:10 but a job loads it at 10:02, an analyst
querying the pipeline at 10:01:30 may still see 100. This example implements the
collector view. Phase 1 will retain ingestion metadata.

## 2. Calculate before coding

Volume is total units. Notional is the sum paid for those units. A common unit
price that gives the same cost must satisfy

$$p^* \sum_i q_i = \sum_i p_i q_i, \qquad
p^* = \frac{\sum_i p_i q_i}{\sum_i q_i}.$$

The arithmetic mean of 100 and 101 gives 100.5. Buying 30 units at that price
would cost 3015, yet the trades cost 3020. The second price deserves twice the
weight because twice as many units changed hands.

| Receipt cutoff | Visible versions | Notional / volume | Eight-place result |
|---|---|---|---|
| 10:00:21 | T1.0, T2.0 | (1000 + 2020) / 30 | 100.66666667 |
| 10:01:10 | T1.1, T2.0 | (1020 + 2020) / 30 | 101.33333333 |
| 10:01:20 | T1.1 | 1020 / 10 | 102.00000000 |

Those ratios were entered separately in [expected.json](../../fixtures/expected.json).
Nothing in the test regenerates that file. If all trades disappear, division by
zero has no economic interpretation. Return no bar. A synthetic zero price would
create a spurious crash in returns.

## 3. Follow the program

Run `make demo`. Make sets PYTHONPATH to src so that Python can import the package
in a source checkout. The -m option runs the [demo module](../../src/marketlake/demo.py)
inside that package, which makes its relative imports work. Running the file directly
can give “attempted relative import with no known parent package”.

The main guard runs main() only when executed as a program. Path resolves the fixtures
relative to the module. The list comprehension decodes each line into a dictionary.
For each expected record, pop removes the cutoff from that freshly parsed dictionary.
Only the three output fields remain for equality comparison. SystemExit stops the
command if even one digit differs. These are read-only inputs on disk.

### Validate the envelope

In [contracts.py](../../src/marketlake/contracts.py), Event is a type alias for a
dictionary whose values may have different types. An annotation helps a type checker.
Python still accepts bad values at runtime, so validate(row) checks the exact key set,
identifiers, numbers, event kind and operation. It returns None on success and raises
ValueError at the first violation. A missing field differs from a known null.

Try `isinstance(True, int)` in Python. It returns True. The integer helper tests
the exact type to keep an accidental boolean from becoming quantity one.
price accepts plain decimal text and builds Decimal directly. Starting from a float
can bake an approximation into a later exact computation. The active tuple tells
the loop which fields must have values. A tombstone has an empty tuple. For a
quote, matching prices are a locked market, while a higher bid than ask violates
our synthetic venue rule. The portable schema describes shape. The cross-field
price comparison belongs in code.

### Resolve the visible state

Read [resolve](../../src/marketlake/reference.py). An iterable can be a list or a
one-pass generator. A tuple such as ("seed", "SIM", "T1") is immutable and can
index a dictionary. A set stores the keys with unresolved disagreement.

```text
for each valid row received by cutoff
    when identity is new or revision is greater
        save row and clear this identity's conflict
    when revision ties
        compare economic fields and remember any disagreement
        for equal economics keep earliest receipt
reject any remaining conflicts
emit winners in key order, omitting retractions
```

Walk through the 10:01:10 cutoff in reverse file order. The retraction is too
late. Save T1.1, then T2.0. T1.0 has lower rank, so the dictionary stays unchanged.
If two incompatible T1.0 records arrive first, a conflict remains until T1.1.
Raising immediately on the first disagreement would make shuffled input behave
differently. Dropping tombstones before ranking would bring T2 back from the dead.

The dictionary scan is expected O(n) for n fixed-width records with bounded keys.
Sorting k identities for stable output adds O(k log k). Extra state is O(k).
Sorting the entire input is simpler for some grouped engines but costs O(n log n)
in a comparison sort. This one-machine oracle will not model Spark's network shuffle.

### Sum and round once

totals consumes resolved events. It skips quotes, remembers the first group and
rejects a second minute, instrument or venue. A localcontext temporarily raises
decimal precision to 64 digits, then restores the caller's settings. Volume fits
a signed 64-bit integer. The exact notional allows 30 whole and eight fractional
digits. The guard rejects overflow before export. quantize rounds to the nearest
multiple of 0.00000001. At an exact midpoint choose the even last digit, so
1.000000005 becomes 1.00000000 and 1.000000015 becomes 1.00000002. The function
scans once with constant accumulator space. For daily aggregation preserve sums,
since averaging minute VWAPs gives quiet and busy minutes equal weight.

## 4. Verify and debug

Run `make test`. In [test_contracts.py](../../tests/test_contracts.py) the permutations
test tries 4! = 24 orderings, triples each sequence and checks every cutoff. No random
seed is needed. The conflict test tries all six arrangements of two variants and their
replacement. The boundary test subtracts one nanosecond from the start of a minute.
The overflow test catches totals which Python integers can represent but storage cannot.
The price tie test catches ordinary half-up rounding. A failed assertion will show
the difference. Print the winner keys first, then inspect quantity and notional.

If a final volume of 30 appears, check whether a tombstone was filtered too early.
If an older cutoff loses T1 entirely, check whether ranking happened before filtering.
If a timestamp fails validation, check seconds versus nanoseconds before changing bounds.

The [integration probe](../../scripts/runtime_probe.py) repeats the three cutoffs
with Spark windows. Partition by identity, order revisions descending and keep rank
one before removing tombstones. Explicitly cast the quantity to 19 decimal digits
to preserve the eight-digit product scale. A temporary directory scopes disk writes.
DuckDB reads the resulting Parquet and compares exact numeric values. This checks
engine interoperability for a unique fixture. General conflict handling, repeatable
ingestion and recovery need separate tests.

## 5. Exercises and checkpoint

1. Predict the visible price and volume at 10:01:09 and one second later.
2. Retract T1 as well at 10:01:30. Add a test for the now-empty minute.
3. Move T1.1 to 10:02. Which groups must a future incremental job recompute?
4. Explain why a collector cutoff alone cannot guarantee reproducible backtests.

[Solutions](solutions.md) · [Interview practice](../interview/README.md)

- [ ] Trace validate → resolve → totals without reading the output first.
- [ ] Derive VWAP from conserved notional and explain why an empty bar is absent.
- [ ] Explain why revision outranks arrival order and why identity omits instrument.
- [ ] Distinguish the Python oracle from persistence and warehouse verification.

Next study physical file identity and manifests in [the roadmap](../../ROADMAP.md).
