# Phase 0 report · Foundations

1. **Objective.** Freeze V1 contracts and demonstrate an independently checkable correction.
2. **Implemented.** Strict events, visible revisions, one-minute totals, portable schemas, runtime probe and CI definition.
3. **Files.** The [code map](learning/README.md) lists the new files, responsibilities and dependencies.
4. **Concepts.** Identity, three clocks, tombstones, decimal precision and snapshot selection.
5. **Decisions.** Keep the dictionary oracle independent of distributed SQL. Compare economic values before publication. See [architecture](architecture.md).
6. **Walkthrough.** The [lesson](learning/phase_0.md) traces each row from JSON through validation and reduction.
7. **Reproduce.** Run `make test demo` from the root. See [runtime instructions](testing.md) for the separate integration path.
8. **Example.** The two trades produce 3020/30, then 3040/30 and finally 1020/10. Observed VWAPs were 100.66666667, 101.33333333 and 102.00000000.
9. **Local checks.** Python 3.12.6 ran nine unit tests including duplicates, conflicts, rounding, limits and all 24 permutations. All nine passed. Pytest also passed the same nine.
10. **Gates.** P0-C passed locally. [Acceptance ledger](acceptance.md) records engine and educational status.
11. **Issues.** Package hosts did not resolve locally. Kept the standard-library path executable independently and isolated Java checks in CI.
12. **Learning.** Read the [index](learning/README.md), attempt four exercises and check the solutions. Reviewed cutoff examples against demo output.
13. **Limits.** No persistent pipeline, production merge, performance baseline or warehouse evidence yet.
14. **GitHub.** Check [current runs](https://github.com/harshikbenz/MarketLake/actions) for the checked commit and results.
15. **Next.** Distinguish physical retries from logical duplicates by assigning file digests and row numbers in Phase 1.
