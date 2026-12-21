# Learning MarketLake

## Beginner path

1. Know how to run a terminal command, multiply decimals and read a Python dictionary.
   Read the [problem and contracts](../specification.md). Try explaining how a late
   correction differs from a duplicate.
2. Work through [Phase 0](phase_0.md) with [four lines of data](../../fixtures/events.jsonl)
   and [expected totals](../../fixtures/expected.json). Trace the dictionaries on paper.
3. Run [the tests](../../tests/test_contracts.py). Attempt the exercises before opening
   [answers](solutions.md). Give the [interview walkthrough](../interview/README.md).
4. Study [the design](../architecture.md) and [runtime experiment](../../scripts/runtime_probe.py).
5. Work through [Phase 1](phase_1.md). Trace the eight-row audit, reproduce it with
   [the integration suite](../../tests/delta_ingestion.py) and explain the
   [three-submission result](../results/phase-1-replay.json).
6. Continue to [Gold and historical snapshots](phase_2.md). Predict the effect of moving a trade across midnight.
7. Work through [Phase 3](phase_3.md). Trace the stage, conditional SQL update and a retry after lost acknowledgement.
8. Study [research SQL and reproducibility](phase_4.md). Reconstruct a corrected minute, then read the measured plans and check the archive comparison.
9. Study [identity and recovery](phase_5.md), give the [ten-minute demo](../recovery-demo.md) and compare your explanation with the [interview brief](../interview/portfolio.md).

10. Run [Spark standalone](phase_6.md) and identify which executors wrote shuffle data.

11. Study [PostgreSQL transactions and research windows](phase_7.md). Predict the reader price after each injected failure.

12. Follow [a scheduled day](phase_8.md) and compare a retry with a backfill.

13. Investigate [scale and query plans](phase_9.md). Explain what a measured speedup covers.

14. Review [the release audit](phase_10.md). Trace the reader prices across both failures.

15. Rebuild [real exchange trades](phase_11.md) and explain how a failed day resumes.

## Technical review path

Start with [gates](../acceptance.md), skim [contracts](../../src/marketlake/contracts.py)
and [resolution](../../src/marketlake/reference.py), run [verification](../testing.md),
then inspect [status](../../STATUS.md). Verify latest remote checks before resuming.

## Repository map

| Location | Responsibility and when to edit |
|---|---|
| [README](../../README.md), [roadmap](../../ROADMAP.md), [status](../../STATUS.md) | Entry point, release scope and live handoff. Update on phase or verification changes. |
| [Phase report](../phase-0.md), docs and interview | Evidence, architecture, verification, teaching and rehearsal. Revise with every behaviour change. |
| [Event](../../schemas/event_v1.json), [instrument](../../schemas/instrument_v1.json), [publication](../../schemas/publication_v1.json) | Portable wire contracts. Migrate deliberately and update Python validation and fixtures together. |
| fixtures and tests | Hand-derived oracle inputs and assertions. Add the smallest counterexample when fixing a bug. |
| [Package](../../src/marketlake/__init__.py) and [demo](../../src/marketlake/demo.py) | Package marker and checkout entry point. Demo imports reference, reference imports contracts. Keep the dependency direction one way. |
| [Makefile](../../Makefile), [tool configuration](../../pyproject.toml), [lock](../../requirements.lock) | Commands, Python constraints, lint/type settings and pinned environment. Update when verifying new runtimes. |
| [Workflow](../../.github/workflows/ci.yml), [links](../../scripts/check_docs.py), runtime probe | Run the same targets in CI. Change for new jobs, expected documents or compatibility tests. |
| [Development guide](../../AGENTS.md) | Working agreements for future phases. Update only when the development method changes. |
| [Ignore rules](../../.gitignore) | Exclude local data, environment and build products. Check staged files before pushing. |

## Learning coverage

| Phase | Difficulty and prerequisites | Learning objective | State |
|---|---|---|---|
| 0 | Beginner to intermediate, Python basics | [Explain visible revisions and exact VWAP](phase_0.md) | Available |
| 1 | Intermediate, Phase 0 | [Map file rows to logical history](phase_1.md) | Available |
| 2 | Intermediate, Phase 1 | [Repair days and recover](phase_2.md) | Available |
| 3 | Intermediate, Phase 2 and SQL | [Publish and reconcile a candidate](phase_3.md) | Offline available, live pending |
| 4 | Intermediate, local pipeline | [Interpret measurements and external discrepancies](phase_4.md) | Available |
| 5 | Review, prior evidence | [Rehearse recovery and defend the evidence](phase_5.md) | Local available, live optional |
| 6 | Intermediate, Spark and the Phase 5 receipt | [Prove work on separate executors](phase_6.md) | Available |
| 7 | Intermediate, SQL joins and Phase 6 | [Trace a transaction and derive volatility](phase_7.md) | Available |
| 8 | Intermediate, Phases 6 and 7 | [Diagnose stale input and retry a lost reply](phase_8.md) | Available |
| 9 | Intermediate, Spark shuffles and SQL plans | [Explain worker recovery, skew and the timings](phase_9.md) | Available |
| 10 | Review, Phases 0–9 | [Reproduce a release and defend its limits](phase_10.md) | Available |
| 11 | Intermediate, Phases 4, 6 and 7 | [Reconcile real trades and publish SQL days](phase_11.md) | Available |

Before advancing, check that you can run the example, reconstruct the winner map,
explain a failing test and identify one claim that the tests cannot support.

## Phase 1 code map

| Read in order | Responsibility and dependencies |
|---|---|
| [Config](../../configs/local.json), [CLI](../../src/marketlake/cli.py) | Source size, seed, paths and quality policy. Dispatches file utilities before importing the optional engine. |
| [Manifests](../../src/marketlake/manifests.py) | Contract integer checks, hashing, immutable writes, verified bytes. Edit with [file tests](../../tests/test_ingestion.py) for new formats. |
| [Generator](../../src/marketlake/synthetic.py) | Builds a contract-compatible traffic sample using the manifest serializer. Extend for new synthetic cases. |
| [Intake](../../src/marketlake/intake.py) | Applies v1 validation and economic equality, annotates outcomes. Update when revision semantics change. |
| [Engine](../../src/marketlake/engine.py), [lake](../../src/marketlake/lake.py) | Session configuration shared with the probe, Spark joins and windows, Delta storage, provisional current view and quality checks. |
| [Integration tests](../../tests/delta_ingestion.py), [audit](../../scripts/replay_audit.py) | Distinguish edge-case correctness from the larger replay. Both call process_batch against temporary tables. |
| [Report](../phase-1.md), [contract](../ingestion.md) | Record the acceptance evidence and behaviour of this increment. |

## Phase 2 code map

Start with the [guided lesson](phase_2.md), then the [runbook](../gold.md).
For a quick review begin with the [phase report](../phase-2.md) and executable tests.

| File | Read or change it for |
|---|---|
| [Contracts](../../src/marketlake/contracts.py), [compatibility tests](../../tests/test_temporal.py) | Version normalization before the Phase 1 fingerprint and quarantine decision |
| [Dimensions](../../src/marketlake/dimensions.py) | Catalog interval validation and effective joins before aggregation |
| [Gold](../../src/marketlake/gold.py) | Receipt cutoffs, changed identities and lazy Spark group computations |
| [Snapshots](../../src/marketlake/snapshots.py) | Delta and Parquet outputs, DuckDB reconciliation and trusted reads |
| [Pipeline](../../src/marketlake/pipeline.py) | CLI orchestration, callbacks to Phase 1, ledger, backfill and approval order |
| [Financial](../../tests/gold_engine.py) and [recovery](../../tests/publications.py) tests | Numerical examples, lookup boundaries, holds, retries and archive integrity |
| [Independent audit](../../scripts/audit_gold.py) | Exact aggregate checks for a pristine revision-zero publication |

## Phase 3 code map

| Read in order | Responsibility |
|---|---|
| [Config](../../configs/cloud.json), [template](../../jobs/databricks/job.json), [Spark job](../../jobs/databricks/smoke.py) | Scope, job limits, input replay, export and receipt |
| [Downloader](../../scripts/download_bundle.py), [publisher CLI](../../scripts/cloud_smoke.py) | Verify remote identity and hashes, separate dry runs from live operations |
| [Bridge](../../src/marketlake/bridge.py), [warehouse](../../src/marketlake/warehouse.py) | Define SQL columns, compare typed values, control transaction and retry |
| [Setup](../../sql/snowflake/setup.sql), [load](../../sql/snowflake/copy.sql), [approval](../../sql/snowflake/publish.sql) | Provision project objects, read Parquet and conditionally switch the pointer |
| [Offline tests](../../tests/test_bridge.py), [job test](../../tests/bridge_engine.py) | Compare simulated provider behaviour with the actual local Spark execution |

## Phase 4 code map

| Read in order | Purpose |
|---|---|
| [Research runner](../../src/marketlake/research.py), [SQL examples](../research.md), [fixture](../../tests/research_sql.py) | Verify one approved ID, bind query inputs, calculate the panel and compare its persisted values. |
| [Adapter](../../src/marketlake/binance.py), [pins](../../configs/binance.json), [archive tests](../../tests/test_public.py) | Verify provenance and convert date-specific units. Update pins only after reviewing changed inputs. |
| [Public check](../../scripts/public_check.py) | Exercise real trade history through the existing Spark pipeline in a temporary namespace. |
| [Reproduction](../../scripts/reproduce.py), [measurements](../../scripts/measure.py), [layouts](../../scripts/layout.py) | Run the offline gates, inspect application metrics and compare end results before interpreting timing. |
| [Measurements](../performance.md), [phase report](../phase-4.md) | Read limits and gate evidence before using numbers in a project description. |

## Phase 5 code map

| Read in order | Responsibility |
|---|---|
| [Identity](../../src/marketlake/identity.py) and [publisher](../../src/marketlake/pipeline.py) | Logical content, attempt isolation, orphan handling, approval and no-change branch |
| [Snapshot controls](../../src/marketlake/snapshots.py), [CLI](../../src/marketlake/cli.py) and [comparison](../../src/marketlake/bridge.py) | Guarded pointer changes, verified bundles and independent readers |
| [Demo](../../scripts/recovery_demo.py) and [regressions](../../tests/publications.py) | Inject interruptions, inspect visible data, replay, roll back and restore |
| [Audit](../../scripts/audit_release.py) and [release matrix](../release.md) | Check identities, gates, source versions and the limits of local evidence |
