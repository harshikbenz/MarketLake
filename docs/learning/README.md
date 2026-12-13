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
   Only then move from clean records to immutable files in Phase 1.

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
| 1 | Intermediate, Phase 0 | Map file rows to logical history | Pending |
| 2 | Intermediate, Phase 1 | Repair partitions and reason about crashes | Pending |
| 3 | Intermediate, Phase 2 and SQL | Explain publication and warehouse reconciliation | Pending |
| 4 | Intermediate, local pipeline | Interpret measurements and external discrepancies | Pending |
| 5 | Review, prior evidence | Defend trade-offs and recreate the demo | Pending |

Before advancing, check that you can run the example, reconstruct the winner map,
explain a failing test and identify one claim that the tests cannot support.
