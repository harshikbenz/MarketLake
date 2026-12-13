# Phase 1 · Can we account for every row?

A vendor retries a file after a timeout. Later, it sends a new file containing
an old trade and a corrected price. Counting each delivery inflates volume.
Discarding every repeated ID loses the correction. Our job is to distinguish
those cases **before** computing a bar.

Work through [the four original events](../../fixtures/events.jsonl) and
[the Phase 0 cutoff example](phase_0.md) first. You need Python dictionaries,
integer arithmetic and the meaning of a trade, quote and retraction. No Spark
experience is needed for the first exercise.

## 1. Three questions, three keys

| Question | Key | Example |
|---|---|---|
| Have we stored these exact bytes at this position? | File SHA-256 and one-based line | File X, line 2 |
| Which business fact can this message change? | Source, venue, event ID | seed, SIM, T1 |
| Is this the same version of that fact? | Business identity plus revision | seed, SIM, T1, 0 |

A hash compresses arbitrary bytes into a fixed-length identifier. Changing a
space changes the file hash. That matters for provenance. For economic equality,
the price strings "100" and "100.00" describe the same amount. We validate
first, format both to eight places, exclude receipt time, serialize keys in
a fixed order and hash again. One digest names a file, another names a version's
economic payload. SHA-256 collisions are assumed negligible. Verifying a digest
cannot prove that whoever supplied the digest was honest.

An instrument is intentionally **outside** the event key. To understand why,
imagine changing T1 from instrument I1 to I2. With the instrument in the key,
both instruments would now have a trade. With the agreed key, T1.1 supersedes
T1.0. Phase 2 must still repair both instruments' aggregates.

## 2. Generate and inspect a batch

From the repository root, run `make generate inspect`. Read
[local.json](../../configs/local.json), then [generate](../../src/marketlake/synthetic.py).
A seed initializes a private pseudorandom sequence. With the same Python runtime
and parameters you can reproduce price, size and receipt delay. Times are evenly
spaced across the configured interval. A trade round visits all ten instruments,
then a quote round does the same. The first and eleventh records belong to I1.
Change only the seed in a separate config with a new input directory to compare.
These values exercise parsing and scale. They do not model volatility or liquidity.

A generator yields one encoded row at a time. Try `list(range(3))` to visualize a
sequence, then `next(iter(range(3)))` to consume just one element.
[write_batch](../../src/marketlake/manifests.py) consumes the generator into a
bounded byte buffer. This avoids keeping all generated Python dictionaries alive.
The file is first written privately and linked into place. Linking cannot replace
an existing file. Identical reruns are safe. A different dataset needs a fresh
directory. A partially created directory without its manifest is never eligible.

A manifest describes the ordered inputs. validate_manifest checks the exact
keys, integer schema, local names, byte limit, count and digest. Batch and
SourceFile are frozen dataclasses. Their attributes cannot be reassigned, and
the contents use immutable bytes and tuples. Processing the verified bytes
closes a gap where a file might be replaced between verification and parsing.
For example, `b"a\\n\\nb"` contains three physical lines. Its middle line is
invalid, yet dropping it would corrupt the position of the last line.

## 3. Trace eight deliveries by hand

Follow test_physical_audit in the [Delta test](../../tests/delta_ingestion.py).
We create two identical A trades, two B trades that disagree, a locked quote,
a crossed quote and two unparseable lines. All are in one file.

| Line | Observation | Decision | Why |
|---|---|---|---|
| 1 | A at 100 | accepted | First unique T1.0 |
| 2 | A at 100 | duplicate | Same revision and economics |
| 3 | B at 101 | conflict | Another price for T2.0 |
| 4 | B at 500 | conflict | No authority to select either price |
| 5 | bid 100, ask 100 | accepted | Zero spread allowed |
| 6 | bid 101, ask 100 | invalid | Crossed at this venue |
| 7 | Truncated JSON | invalid | Missing object body |
| 8 | Byte FF | invalid | Invalid UTF-8 |

Check the conservation equation before trusting any price.

$$N_{physical}=N_{accepted}+N_{duplicate}+N_{conflict}+N_{invalid}=2+1+2+3=8.$$

All eight rows stay in Bronze. Five have a quarantine entry. Only two distinct
revisions reach Silver. The quote does not contribute trade volume. Three
invalid rows out of eight exceed 0.1%. There is also one unresolved identity.
A valid table write can therefore produce a blocked quality decision.

Open [intake.py](../../src/marketlake/intake.py). Record carries provenance,
original bytes, parsed data and a decision. parse_record turns invalid encoding,
JSON and contract errors into reasons. decode_batch yields one Record per new
line. A set holds unique fingerprints for each revision. In Python,
`{"100", "100"}` has length one. Adding "101" changes its length to two.

```text
collect previous fingerprints for the touched revision keys
collect all valid new fingerprints by revision
for every physical record in manifest order
    preserve validation failure if invalid
    quarantine if this key has multiple fingerprints
    otherwise flag duplicate if key already seen
    otherwise accept and remember the key
```

Two passes prevent accepting line 3 before discovering line 4. For n new
records of bounded size and k touched keys the expected hash-table work is
linear in n plus k. Raw bytes and parsed records dominate memory. The prior
lookup is a separate distributed operation and can scan older data. These
bounds do not imply constant-time historical lookups.

## 4. From a Python list to a Delta table

[cli.py](../../src/marketlake/cli.py) dispatches three commands. generate and
inspect use the standard library. Only run imports [engine.py](../../src/marketlake/engine.py)
and [lake.py](../../src/marketlake/lake.py). This keeps the first exercise available
without Java. inspect sees just one manifest. A row it calls accepted can still
conflict with stored history.

Run `make ingest` in the [integration environment](../testing.md).
A Spark session coordinates distributed computations. A DataFrame describes a
typed table and the operations that produce it. Calling where constructs a plan.
Writing a table or calling collect asks Spark to execute it. collect moves rows to
the driver's memory, so use it only for bounded results. A Delta transaction log
tells readers which Parquet files belong to each committed version.

1. process_batch verifies the manifest. _bronze checks existing files for matching
   count, distinct line positions and endpoints. For n positive rows, n distinct
   integer positions between 1 and n prove there are no missing positions.
   In the single-writer design, one append commits every unseen file together.
2. _prior uses a left semi join. It keeps historical rows whose revision keys
   occur in this incoming batch. Within each key, min and max fingerprints are
   enough to test agreement. If the endpoints of a sorted set coincide, every
   element coincides. At most two fingerprints return per touched revision.
3. _physical converts validated strings to decimals under an explicit Spark schema.
   The raw binary column can preserve line 8 even though no UTF-8 string can.
   Invalid economics stay null. _merge inserts quarantine records by physical key.
4. _silver uses a window, a calculation across related rows without collapsing
   all columns. Partition by revision key, order by receipt then file and line,
   and keep rank one. This gives one source row per merge key. Independently keep
   the earliest ingestion time. The Silver merge can lower the first known receipt
   when a repeat arrives with an earlier timestamp. It cannot replace a price.
5. current ranks the retained history by descending revision, then drops winning
   retractions. It checks unresolved first. If A.0 was accepted yesterday and
   contradicted today, history stays intact but the latest view refuses to serve.
   A clean A.1 repairs this disagreement. These are provisional events for
   inspection. The final publication process will also enforce quality and age.
6. Metrics distinguish current-batch outcomes from unresolved keys across the
   lake. The rate check uses integer cross multiplication. Exactly 1 invalid in
   1,000 passes the default. An empty file gives zero counters without division.

Ordering for a window can require a shuffle and sort. A shuffle redistributes
records so a worker sees each complete group. A large repeated ID can make a
single worker expensive. This phase establishes a baseline. The driver limit
and full historical scans should be revisited with Phase 4 measurements.

## 5. Run, investigate and explain

Run `make test` for the [offline tests](../../tests/test_ingestion.py), then
`make integration` for actual Delta storage. The integration suite uses isolated
temporary directories. test_replay_and_revisions submits the first file three
times and compares every Silver value, including timestamps. Next it disputes A,
repairs it, retracts B and submits earlier receipts for both original rows.
A.0 remains disputed. Only the uncontested B.0 may lower its first receipt. The latest trade
must remain A.1 at 102. test_rename_and_move separates a filename change from
a genuine instrument change. test_empty ensures a typed empty input works.

If the digest mismatches, recheck the original archive before attempting a rerun.
If an input differs at an immutable path, use a fresh directory. If a batch is
blocked, inspect quarantine reasons, then compare revisions for the affected key.
Never delete the evidence to make a job green. If the JVM fails before the first
row, check Java, Spark and Delta dependencies separately from input validation.

## 6. Exercises and checkpoint

1. Change only the filename. Predict new physical rows and the reused count.
2. For 999 valid rows and one invalid row, check the default rate. Remove one
   valid row. Does the result change?
3. Give A.0 three deliveries with price 100, then 101, then 100 in one batch.
   Predict the outcomes, then compare against the disagreement test.
4. Propose a test that distinguishes late arrival from an old revision. What
   happens if a process dies just after the Bronze commit?

[Solutions](solutions.md) · [Interview questions](../interview/README.md)

- [ ] Explain every term in the conservation equation using the eight rows.
- [ ] Rebuild the two-pass classification algorithm without looking at the code.
- [ ] Justify both window orderings and the immutable merge key.
- [ ] Distinguish retry safety from atomic publication across tables.

Next in [Phase 2](../../ROADMAP.md), use the revision history to repair a minute,
preserve old results and test interruptions between commits.
