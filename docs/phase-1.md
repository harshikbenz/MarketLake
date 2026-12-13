# Phase 1 completion report · From files to revision history

## Objective and implementation

Account for every physical record and prevent duplicate economic revisions.
The local CLI generates immutable inputs, checks integrity, classifies deliveries,
and writes four typed Delta tables under a single-writer assumption.

| Files changed | Responsibility |
|---|---|
| configs/local.json, cli.py, synthetic.py | Defaults, command dispatch and seeded trade and quote generation |
| manifests.py and intake.py | Verification, decoding, fingerprints and exclusive decisions |
| engine.py, lake.py, runtime_probe.py and reference.py | Shared Spark setup, Delta operations and exact typed price handling |
| test_ingestion.py, delta_ingestion.py, replay_audit.py | Independent edge cases, persisted checks and three-run comparison |
| Makefile, workflow, link checker, docs and trackers | Commands, automation, evidence, exercises and handoff |

## Concepts, decisions and walkthrough

The [lesson](learning/phase_1.md) traces an eight-line delivery. A verified byte
buffer prevents a changed file from being processed after verification. Physical
file keys and logical revision keys serve different purposes. A two-pass
fingerprint check prevents selecting the first price in a disputed group.
Spark ranks duplicates before the Delta merge and preserves the two earliest
timestamps independently. The [contract](ingestion.md) records the trade-offs.

## Reproduce and observe

Follow [setup](testing.md). Run `make generate inspect`, then `make ingest`.
For isolated verification run `make check runtime integration` and `make audit-replay`.
The default generator yielded 100,000 accepted records over 10 instruments and
two UTC days. The [local audit](results/phase-1-replay.json) records seed, hash,
configuration, runtime, checks and counts. The synthetic workload establishes
repeatability under this distribution. No performance or real-feed claim follows.

| Local check | Expected | Observed | Gate |
|---|---|---|---|
| Unit suite, Ruff and strict mypy | All pass | 18 tests passed, no findings | P0 regression and intake |
| Spark and Delta integration | Empty input, rejection audit, rename and move, history, quality policy | Five tests passed | LH-A1, P1-R |
| Adversarial file | Eight physical lines equal 2 accepted + 1 duplicate + 2 conflict + 3 invalid | Exact counts, raw order and five quarantine entries matched | LH-A1 |
| Three identical submissions | No multiset differences from version zero | 100,000 Bronze, 100,000 Silver, zero quarantine, one quality record | P1-R |
| Revision example | Exact VWAPs before and after price change, final trade at 102 | 100.66666667, 101.33333333 and one trade of 10 at 102 | P1-R |

## Debugging and educational review

The first local Spark startup failed during jar transfer. Passing installed
Delta jars on the local driver classpath allowed startup. The first financial
comparison exposed Decimal versus JSON text. A regression test now checks
that the calculator accepts persisted decimals while input validation stays
strict. A later assertion treated a repeat of disputed T1.0 as uncontested.
The corrected test verifies that it remains disputed and that an earlier
receipt for uncontested T2.0 updates the first receipt without changing the
first ingestion. The separate invalid-file alias test prevents bypassing the
quality threshold by renaming a file.

EDU covers [reading order](learning/README.md), worked example, [answers](learning/solutions.md)
and [interview questions](interview/README.md). Checked the eight-row trace
against the Delta assertions and the 100,000-row report against the audit.

## Limits, GitHub and next work

The driver buffers a bounded batch. Local Spark emitted large-task and Python
socket resource warnings. These deserve profiling ahead of scale tests.
One writer must retry an interrupted manifest before starting another.
No guarantees yet for crash recovery, publication or cloud operations.
[Actions](https://github.com/harshikbenz/MarketLake/actions) runs the offline,
static, engine and small Delta tests per commit. The large audit is local.
Next build Phase 2 Gold and verify the remaining LH-A2 and LH-A3 assertions
against actual persisted bars before attempting publication.
