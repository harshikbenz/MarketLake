# Phase 0 completion report · Foundations

1. **Objective.** Freeze V1 contracts and demonstrate an independently checkable correction.
2. **Implemented.** Strict events, visible revisions, one-minute totals, portable schemas, runtime probe and CI definition.
3. **Files.** The [code map](learning/README.md) lists the new files, responsibilities and dependencies.
4. **Concepts.** Identity, three clocks, tombstones, decimal precision and snapshot selection.
5. **Decisions.** Keep the dictionary oracle independent of distributed SQL. Compare economic values before publication. See [architecture](architecture.md).
6. **Walkthrough.** The [lesson](learning/phase_0.md) traces each row from JSON through validation and reduction.
7. **Reproduce.** Run `make test demo` from the root. See [runtime instructions](testing.md) for the separate integration path.
8. **Example.** The two trades produce 3020/30, then 3040/30 and finally 1020/10. Observed VWAPs were 100.66666667, 101.33333333 and 102.00000000.
9. **Local checks.** Python 3.12.6 ran nine unit tests including duplicates, conflicts, rounding, limits and all 24 permutations. All nine passed. Pytest also passed the same nine.
10. **Gates.** P0-C passed locally. P0-R passed in CI. EDU passed for Phase 0 after link checks, source walkthrough, example replay and verification of the tombstone exercise. [Acceptance ledger](acceptance.md) records engine and educational status.
11. **Issues.** Package hosts did not resolve locally. Kept the standard-library path executable independently and isolated Java checks in CI.
12. **Learning.** Read the [index](learning/README.md), attempt four exercises and check the solutions. Reviewed cutoff examples against demo output.
13. **Limits.** No persistent pipeline, production merge, performance baseline or warehouse evidence yet.
14. **GitHub.** Pushed c27cd9d and 4c34982 to main. [Run 49146512072](https://github.com/harshikbenz/MarketLake/actions/runs/49146512072) passed both offline jobs and the integration job. Check [current runs](https://github.com/harshikbenz/MarketLake/actions) for the checked commit and results.
15. **Next.** Distinguish physical retries from logical duplicates by assigning file digests and row numbers in Phase 1.

## Verification record for 4c34982

| Check | Expected | Observed | Result |
|---|---|---|---|
| Offline Python 3.11 and 3.12 | Nine tests pass and three cutoffs match hand totals | Both jobs green | Pass |
| Ruff, strict mypy, pytest | No findings or failures | Clean, four typed source files and nine passing cases | Pass |
| Java 17, Spark 3.5.5, Delta 3.3.1 | Four revisions at table version zero | Count assertion passed | Pass |
| PyArrow 19.0.1 and DuckDB 1.3.2 | Scale 8, exact (volume, notional) at each cutoff | (30, 3020.00000000), (30, 3040.00000000), (10, 1020.00000000) | Pass |

The integration job ran on GitHub's Linux runner. The local Mac ran the Python
reference only. This is a bounded runtime compatibility check. No cloud release
gate or performance target is claimed.
