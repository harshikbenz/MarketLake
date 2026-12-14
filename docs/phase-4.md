# Phase 4 completion report · Local evidence and research SQL

## 1. Objective

Make a published market snapshot queryable, prove a fresh run can reproduce
its economic values and check real spot bars against an independent source.

## 2. Functionality

Added five parameterized queries, an as-of Parquet panel, two public archive
fixtures downloaded on demand, a fresh offline verification command, a
controlled correction benchmark and a comparison of two file layouts.

## 3. Files

| File | Responsibility | Change |
|---|---|---|
| [Research module](../src/marketlake/research.py) and [SQL inventory](research.md) | Query approved versions | Added dispatch, parameter checks, exports and five SQL files |
| [Binance adapter](../src/marketlake/binance.py), [pins](../configs/binance.json), [public check](../scripts/public_check.py) | Validate public inputs | Added year-specific time conversion, integer lots and candle comparison |
| [Engine](../src/marketlake/engine.py), [measurement](../scripts/measure.py), [layout](../scripts/layout.py), [reproduction](../scripts/reproduce.py) | Observe and reproduce results | Added optional event logs, stage metrics, paired trials and logical hashes |
| [Public tests](../tests/test_public.py), [research tests](../tests/research_sql.py), Makefile and workflow | Prevent regressions | Added synthetic archive failures, SQL fixtures, CLI targets and CI reproduction |
| [Learning path](learning/README.md), [report](performance.md), [runbook](research.md), trackers and link checker | Teach and retain evidence | Recorded methodology, raw measurements, limits and further reading |

## 4. Concepts

Point-in-time availability, stable identifiers, half-open time windows, dense
ranking, full outer joins, decimal scale, physical versus logical identity,
query plans, partition pruning, repeat trials and exact cross-checks.

## 5. Design decisions

Use the same Spark aggregation for real and generated trades. Keep the public
BTC quote currency and the unknown live receipt time outside the synthetic
USD publication contract. Exclude only the run-specific publication ID when
comparing equivalent financial outputs. Retain all fields when validating a
single version. Use one file per small table given the measured day layout.

## 6. Walkthrough

Start with `research.query`. It checks approved files, binds views and parameters
and runs one of the five queries. The audit derives expected values separately
from raw events. The correction experiment compares sorted economic rows
and checks both directions for duplicate-sensitive differences. The archive
job verifies the source, resolves events and compares every UTC minute.

## 7. Reproduction commands

Use the [installation](testing.md) and [runbook](research.md) to prepare Java,
Python and cached jars. From the root run

```sh
make check research-test
make reproduce
make public-fetch
make public-check
```

Only `public-fetch` downloads the public data. The offline command does not
require access to either provider.

## 8. Observed example

Changing 15 lots from 100.63 to 123.45 increased the first minute's VWAP
from 100.49580645 to 111.53774194. Its volume stayed at 31. All other minutes
were unchanged. Read the [raw trials](results/phase-4-benchmark.json) and
[layout plans](results/phase-4-layout.json) for the measurements.

## 9. Tests

| Test | Expected | Observed | Result |
|---|---|---|---|
| Offline validation, Ruff and mypy | Clean checks | 30 tests and 18 typed modules | Pass |
| Local Spark regression | Ingestion, financial, recovery and bridge fixtures agree | 5 + 3 + 3 + 1 tests and runtime probe | Pass |
| Research fixtures | All five queries, cutoffs, ties, missing quotes, moves, archived IDs and persisted row | Four tests passed | Pass |
| Public replay | Four checksums, 2,880 minutes accounted for | 2,851 exact active and 29 zero-trade minutes. Second download produced the same report | Pass |
| Paired correction | Every financial key and value equal across six runs | All three tables matched both ways | Pass |
| Independent panel | Zero rows before availability, 20 at equality | Exact match with independently checked daily rows and source metadata | Pass |

## 10. Acceptance

LH-A8 and REAL passed locally. See the [acceptance ledger](acceptance.md).
The [fresh run](results/phase-4-reproduction.json) passed eight steps and
matched the pinned logical fingerprints for both experiments.
Public verification has [separate evidence](results/phase-4-public.json).

## 11. Issues and fixes

The local DuckDB version rejected a positional placeholder in the COPY output
path. The layout writer now uses the relation API. Its two outputs were checked
against the original before timing. Partition pruning worked but the initial
warm median was higher. PySpark logged socket resource warnings and the host
restricted process inspection. The reported Mac peak covers the driver only.

The [initial remote run](https://github.com/harshikbenz/MarketLake/actions/runs/49216972515)
passed the regular tests and failed at import in the new smoke step. Direct
Python execution bypassed the Makefile's source path. The CI step now uses
`make smoke-test` so the driver and Spark workers inherit the same checkout
path as the other tests. To reproduce in a clean environment, unset
PYTHONPATH before running this target with cached jars.

## 12. Learning documentation

Read the [worked example](learning/phase_4.md), run the [queries](research.md),
try the five exercises, then review [answers](learning/solutions.md) and
[interview practice](interview/README.md). The daily example, correction,
cutoff and coverage calculations were checked against executable outputs.

## 13. Limits

One pair on two selected dates, a 100,000-event local fixture, limited trials,
no five-million-event claim, no real collection clock, no measured cloud costs.
No external account access was required or used.

## 14. GitHub

The [phase history](https://github.com/harshikbenz/MarketLake/commits/main/docs/phase-4.md)
identifies this milestone. Match the commit against the
[workflow](https://github.com/harshikbenz/MarketLake/actions) for current status.
The baseline started from 06e7826 with Phase 4 changes in the working tree.
The final report in chat records the pushed SHA and observed CI outcome.

## 15. Next phase

Phase 5 covers the recovery demo, documentation and evidence audit, portfolio
material and live verification when authorized. The two cloud recovery
boundaries, cross-engine warehouse equality and provider operations still
require real run IDs, query IDs, usage and cleanup evidence.
