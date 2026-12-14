# Phase 2 completion report · Gold and local recovery

## Objective and results

Publish exact financial summaries from revision history, preserve earlier
knowledge and verify local recovery. A managed root holds archived manifests,
a ledger, an instrument dimension, Delta history, immutable Gold versions and
checksummed Parquet. The active pointer changes only after validation.

| New or changed files | Responsibility |
|---|---|
| gold.py, dimensions.py and instruments.jsonl | Time cutoffs, instrument history, affected days, OHLCV, exact VWAP, active minutes and event-weighted spreads |
| pipeline.py, snapshots.py, lake.py and cli.py | Stage callbacks, holds, backfills, file verification, publication and health |
| contracts.py, intake.py, schema_change.jsonl and test_temporal.py | Additive wire metadata and explicit offline migration example |
| gold_engine.py, publications.py and audit_gold.py | Financial fixtures, recovery tests and independent full-size comparison |
| Makefile, workflow, docs and link checker | Reproducible targets, continuous verification, coverage and handoff |

## Walkthrough and reproduction

Read the [lesson](learning/phase_2.md) and [runbook](gold.md). Follow the
[installation guide](testing.md) and run these from a source checkout.

```sh
make check runtime integration gold-test
make generate publish snapshot health
PYTHONPATH=src python3 scripts/audit_gold.py
```

For the last command use a fresh default single-batch publication. The audit
compares exact financial values and business keys. Phase 2 originally used random IDs.
[Phase 5](learning/phase_5.md) now derives the publication ID from the
logical revision history and transform definitions. The [recorded example](results/phase-2-gold.json)
uses CPython 3.12.6, Java 17, Spark 3.5.5 local[2], Delta 3.3.1, DuckDB 1.3.2
and the [seeded configuration](../configs/local.json).

| Check | Expected | Local observation | Status |
|---|---|---|---|
| Offline suite, Ruff and strict mypy | No failures | 20 tests, clean lint and types | Passed |
| Prior engine probe and Delta suite | All three totals match and old tests pass | Three totals and five tests passed | Passed |
| New Spark financial suite | Hand totals, cutoffs, effective symbols | Three tests passed | Passed |
| New publication suite | Stable IDs on retries, restore after three crashes, backfill parity | Three tests with sorted and shuffled subcases passed | Passed |
| Independent raw audit | Every Gold key and value agrees | 28,800 minute bars, 20 daily bars, 28,800 quote summaries matched | Passed |

For example, I1 on Jan 1, 2025 had 2,501 trades, volume 126,443, notional
12,642,410.63 and VWAP 99.98505754. This is synthetic data. The audit covers
the 50,000 trades and 50,000 quotes separately from the correction fixtures.

## Gates and review

[Acceptance](acceptance.md) records local LH-A2 through LH-A5 and the three
local LH-A6 boundaries. EDU includes the [walkthrough](learning/phase_2.md),
[answers](learning/solutions.md), [interview questions](interview/README.md),
source map and local link checks. The hand-worked trade and move examples
were checked against the executable fixtures. The prepared failure tests
caught deliberate interruptions, range truncation and a damaged export.
No unexpected financial mismatch was observed.

One design risk is combining two independently earliest clocks. The historical
query avoids that error by filtering physical observations first. Immutable
snapshots preserve evidence at the cost of copying unchanged rows. The bounded
writer serializes updates and holds later publications behind queued history.
Temporary Spark tasks generated large-task and socket resource warnings on
the local host. Scale, memory and performance conclusions await Phase 4.

## Handoff

[Actions](https://github.com/harshikbenz/MarketLake/actions) runs the offline,
engine and small publication suites. The larger independent audit runs locally.
No cloud account or paid resources were used. Phase 3 adds the Databricks
job, scoped transfer and Snowflake staging and pointer protocol. Its two
additional recovery boundaries require actual warehouse execution.
