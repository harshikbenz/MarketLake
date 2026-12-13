# V1.0 requirements and contracts

A file may repeat a trade, correct it or withdraw it. Summing every row overstates
volume. Replacing the past destroys the evidence behind older research. Our consumer
needs both the best current aggregate and a defensible record of earlier knowledge.
Applications include investigating anomalous returns and reproducing a daily panel.

## Requirements

| ID | Deliverable and dependency |
|---|---|
| LH-01 | Deterministic trades and quotes in immutable UTF-8 JSONL with SHA-256 and row counts. Verify before ingestion. Quarantine bad records with reason, raw payload, file, row and observation time. |
| LH-02 | Spark and Delta raw, historical and aggregate tables. UTC minute and day bars, quote quality, time-aware instrument joins and partition lineage. |
| LH-03 | Pin table versions, export curated Parquet, verify against DuckDB locally and against actual Snowflake candidates before cloud publication. |
| LH-04 | Single writer, idempotent retries, revision conflicts, late updates, retractions, additive schema changes, five crash tests and exact backfill parity. |
| LH-05 | Reproduce offline, retain metrics and manifests, five SQL examples, bounded cloud scripts and separate deployment evidence. |

One synthetic 24/7 venue, USD, immutable IDs and UTC days simplify inference. No exchange
calendar, corporate actions, survival-adjusted universe or profitability claims. Public
spot trades are an additional V1 verification exercise. Archive timestamps alone
cannot establish a live collector's knowledge. Fractional quantities need explicit
instrument lot scaling before conversion to integer lots. Validate prices and notional
in common units before comparing exchange candles. Keep redistribution rights in mind.

## Three clocks and two keys

* Event time chooses the market minute. Receipt time chooses what the collector knew.
  Ingestion time records when the pipeline took custody. To reproduce pipeline availability
  apply both cutoffs before resolving revisions. All cutoffs include equality.
* Bronze retains each (file SHA-256, one-based row), source path, original line, parse
  result, batch ID and ingestion time. Batch ID hashes the canonical ordered manifest.
* Silver keys are (source, venue, event_id, revision). Instrument, time and price may
  change. Retain first receipt and first ingestion. A repeat with the same economic
  payload contributes once. A different receipt time alone does not create a revision.
  For each identity, inspect the highest visible revision. Conflicting variants at
  that revision block publication until a higher revision or audited resolution.
  A winning RETRACT suppresses the entire identity. Never resurrect an older upsert.
* Instrument history joins by stable ID, half-open effective interval and knowledge
  cutoff. Reject ambiguous overlapping visible mappings. A renamed symbol preserves identity.

## Wire and numeric rules

See [event](../schemas/event_v1.json), [instrument](../schemas/instrument_v1.json)
and [publication](../schemas/publication_v1.json) schemas. Require unique JSON keys.
Use integers for nanoseconds, positive whole lots and nonnegative sequence numbers.
Limit timestamps to 2000 through 2099 UTC to reject unit mistakes. Receipt may trail
or precede exchange time due to skew. Track negative delays separately. Require plain
positive decimal price strings with at most ten whole and eight fractional digits.
A locked quote is valid. Reject bid above ask. Absent economics are explicitly null,
including on retractions. Version 1 accepts only listed keys. Future minor additions
require declared nullable fields and migration tests. Renames, unit or type changes
require a new major adapter. Quarantine unknown versions.

## Output contract

Minute key = (publication_id, venue, instrument_id, event_ts_ns DIV 60000000000).
Use 86400000000000 for days. Intervals include the left boundary and exclude the right.
Within a group order by event time, sequence, event ID, then source to break residual
cross-source ties. Open and close follow order. High and low use extrema. Report count,
sum of lots, sum of price times lots, and their ratio rounded once to eight places,
ties to even. Sum daily notionals and volumes before division. No trades means no bar.
Report active minutes separately. Quotes yield count, min, max and event-weighted mean
ask minus bid, never trade volume. Preserve signed int64 IDs where numeric, int64
volume, decimal(18,8) prices and decimal(38,8) notional. Overflow blocks publication.

Reconcile physical rows into invalid, conflict, exact repeat and accepted unique
categories in that priority order. For each divergent revision group count every
new conflicting row as conflict. Retractions and delay are separate annotations.
Block above 0.1% malformed rows or any unresolved winning conflict. An empty file
is recorded with zero counters. After five minutes flag late. Beyond seven days
queue a backfill, report count and oldest age, and withhold those changes from serving.
Rebuild both old and new affected days including emptied buckets. Expand a requested
backfill window across moved trades or fail explicitly. Require fresh rebuild parity.

The Phase 0 fixture checker is deliberately narrower than these pipeline obligations.
It receives parsed, valid envelopes, fails fast on errors and operates on one minute.
