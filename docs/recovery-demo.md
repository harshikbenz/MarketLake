# Ten-minute demo · Which price survives a crash?

Use the [installation guide](testing.md) to set up Java 17, Python and the
engine before the presentation. From the repository root, cache the two
checksummed jars once with `bash scripts/delta_jars.sh`. Run in a fresh
demo directory. Change `RUN` before repeating the exercise. Existing folders
are refused to protect previous work. No provider credentials are involved.

```sh
export MARKETLAKE_DELTA_JARS="$PWD/work/delta-jars/delta-spark_2.12-3.3.1.jar,$PWD/work/delta-jars/delta-storage-3.3.1.jar"
export PYTHONPATH=src
RUN=work/talk-01
make recovery-demo RUN_DIR="$RUN"
```

The [driver](../scripts/recovery_demo.py) uses local Spark, Delta, the
real publication code, DuckDB and PyArrow. It runs without prompts.
The ten minutes include the explanation and inspection below. The
[recorded rehearsal](results/phase-5-recovery.json) took about 51 seconds
through its final checks on one Mac. It deliberately raises a Python
exception during export. It never kills a process or contacts a live venue.

## 0–2 minutes · Establish a price

Show [the four records](../fixtures/events.jsonl). The first minute contains
10 lots at 100 and 20 at 101. Calculate (1,000 + 2,020) / 30 = 100.66666667.
Ask what would happen if we downloaded the file twice. The second delivery
has the same batch digest, publication ID and volume. All three snapshots
together still have only four rows of raw history.

## 2–4 minutes · Change the price without rewriting history

The second batch corrects T1 to 102. The new notional is 3,040. T2 still
contributes 20 lots. Read the output table. A, B and C below stand for the
distinct publication IDs printed by the command.

| Display | Which snapshot | Volume | VWAP |
|---|---|---:|---:|
| initial | A | 30 | 100.66666667 |
| same batch | A | 30 | 100.66666667 |
| correct T1 | B | 30 | 101.33333333 |
| after failed export | B | 30 | 101.33333333 |
| retry T2 withdrawal | C | 10 | 102.00000000 |
| pinned initial | A | 30 | 100.66666667 |
| rollback | A | 30 | 100.66666667 |
| restored | C | 10 | 102.00000000 |

## 4–6 minutes · Interrupt and recover

The withdrawal makes T2's newest revision a tombstone. The writer produces
the minute file for C and then stops before completing the export. Readers
still see B. Look up the failure and the subsequent successful attempt.

```sh
ROOT="$RUN/lake"
python3 - "$ROOT" <<'PY'
import json, sys
from pathlib import Path
for line in (Path(sys.argv[1]) / "ledger.jsonl").read_bytes().splitlines():
    row = json.loads(line)
    if row["stage"] in {"PUBLISHED", "FAILED"}:
        print(row["stage"], row["run"], row["publication_id"], row["attempt"])
PY
```

The last two attempts have different run IDs but the same candidate ID.
The two distinct values of `attempt` show that retry did work. Only the
complete version entered the approval map. The partial files remain in an
isolated attempt directory for investigation.

## 6–8 minutes · Query both versions

```sh
OLD=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["steps"][0]["publication_id"])' "$RUN/receipt.json")
NEW=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["steps"][-1]["publication_id"])' "$RUN/receipt.json")
python3 -m marketlake.research changes --lake "$ROOT" --before "$OLD" --publication "$NEW"
python3 -m marketlake.cli health --lake "$ROOT"
python3 -m marketlake.cli reconcile --lake "$ROOT" --publication "$NEW"
python3 -m marketlake.cli export --lake "$ROOT" --publication "$NEW" --out "$RUN/copy"
python3 scripts/cloud_smoke.py --dry-run --bundle "$RUN/copy" --cleanup-stage
```

Expect one changed minute with volume falling from 30 to 10. Health should
show no interrupted batch or pending records. The reconcile command compares
two local Parquet readers on a bounded bundle. Both should find one minute,
one day and zero quote summaries. Export copies a verified manifest and
three files into a new directory. The final offline command only previews
three staged paths.

## 8–10 minutes · Rollback and limits

The demo already rolled back and restored its private root once. Inspect
`actions` in `receipt.json` for the original reason, time, previous ID and
target. To rehearse manually, use these commands only on the disposable
demo root after the preceding steps. They add two more audit entries.
Run the automated release audit on a fresh, unmodified demonstration.

```sh
python3 -m marketlake.cli switch --lake "$ROOT" --publication "$OLD" --expected-active "$NEW" --reason "review original calculation"
python3 -m marketlake.cli health --lake "$ROOT"
python3 -m marketlake.cli switch --lake "$ROOT" --publication "$NEW" --expected-active "$OLD" --reason "review complete"
```

A rollback changes reader selection. Silver still contains the later revisions.
New writes are blocked until the latest approval is restored. If a target
fails its checksum, preserve the evidence and choose a verified version.
Never edit the control file manually. A cloud publication has a separate
transaction boundary. See the [cloud trial](cloud.md) for the two outstanding
failure checks and [audit](release.md) for release scope.
