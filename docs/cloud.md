# Publication bridge runbook

## Work offline first

[Phase 3 report](phase-3.md) · [Guided lesson](learning/phase_3.md)

From the repository root, run `make cloud-plan` with Python alone. It prints
the namespace, row and time bounds and proposed SQL types. It does no I/O
against either provider. After [engine setup](testing.md), use the example below.

```sh
make bridge-test
# For a new local research directory
make generate publish
export PYTHONPATH=src
PID=$(python3 -c 'import json; print(json.load(open("work/research/control.json"))["active"])')
python3 scripts/cloud_smoke.py --dry-run --bundle "work/research/publications/$PID"
```

The first command runs the real job function on a temporary local Spark
session. The last command checks the active local publication via DuckDB
and PyArrow. A fresh run can have the same logical publication ID but
a different availability time and manifest digest. Compare the two readers
on the same bundle.
Keep the exported row count across all three tables within the configured
limit. The input limit applies separately.

## Before any live run

No cloud run has been verified. The example configuration intentionally fails
live validation. Use one writer per dedicated namespace. Record authorization
for both accounts, namespace, volume, warehouse, cluster, input size, maximum
duration and spending limit in the approved currency. Set independent provider
controls for compute size, automatic suspension and cost monitoring. Stop if the
budget cannot be bounded. The positive spend value is a prerequisite recorded
in configuration. Python cannot enforce a combined provider billing limit.
Job timeouts, individual SQL timeouts and network timeouts have different scopes.

1. Make private copies of [cloud.json](../configs/cloud.json) and
   [job.json](../jobs/databricks/job.json) outside Git. Use an HTTPS workspace
   host, approved Snowflake account, simple database and warehouse identifiers,
   dedicated `MARKETLAKE_` namespace and a volume path of the form
   `/Volumes/catalog/schema/volume/marketlake_dev`. The last component must
   equal the lowercase namespace. Replace all placeholders. Keep the same
   configuration for the job and the publisher. Store credentials separately
   in local provider profiles named `marketlake`. Never include credentials
   in job arguments, receipts, Git or chat.
2. In a separate client environment install the locked local libraries and
   the optional `databricks-sdk` and `snowflake-connector-python` packages.
   Run `python -m pip check` and record exact versions before the trial.
   These clients are outside the tested local lock. Verify account, role,
   approved database and warehouse before creating anything.
3. Grant the job identity access only to its checkout, dedicated compute and
   input/output volume. Use a compatible Delta-enabled runtime with access
   to volume files from Spark and Python. Ensure `src` is importable on
   executors as well as the driver. The job uses path-based Delta directories,
   unregistered in Unity Catalog. Check path support and Parquet file rename
   behaviour on the selected runtime before relying on it.
4. Restrict the Snowflake publisher to the approved warehouse and database.
   It needs to create two project schemas, an internal stage, a file format,
   tables and views, load files and perform DML there. Reserve these names
   for this project. Grant readers only the intended views for current data.
   A separate historical role can read approved versions by ID.

## Prepare the tiny correction experiment

Generate two immutable input directories locally with the repository on PYTHONPATH.

```sh
PYTHONPATH=src python3 - <<'PY'
from pathlib import Path
from marketlake.manifests import write_batch
lines = Path("fixtures/events.jsonl").read_bytes().splitlines()
write_batch(Path("work/cloud/input/initial"), lines[:2])
write_batch(Path("work/cloud/input/correction"), lines[2:])
PY
```

Place those two directories, including both manifests, under the approved
volume prefix's `input` directory. Use the same checkout revision in the
workspace and client. Set a dedicated existing cluster, checkout and config
paths in the private job template. Keep one concurrent run, no automatic
retries and both timeouts within the approved bound. Submit only after the
checks above. First run `--inputs initial` with no parent, then publish it.
For the correction use `--inputs initial correction --parent PARENT_ID`
with the active ID. Each run builds a fresh history from **all** its inputs.
The parent protects publication order. It does not supply input history.

Capture the run ID, output path, publication ID and trusted manifest SHA-256
from the successful job log independently of the downloaded files. Each job
attempt has its own run ID and directory. Equivalent logical histories can
share a publication ID. If a rebuild already matches the active publication,
retain the original approval and verify its original bundle. A warehouse
retry must reuse the exact original manifest and files. Presenting a new
manifest under an active ID fails the hash check.
Set CFG, RUN, PID and SHA from the approved configuration and job receipt.
Use a simple local path with no spaces and an unused destination.

```sh
export PYTHONPATH=src
DEST="work/cloud/downloads/$PID"
python3 scripts/download_bundle.py --execute --config "$CFG" --run-id "$RUN" \
  --publication "$PID" --manifest-sha256 "$SHA" --destination "$DEST"
python3 scripts/cloud_smoke.py --dry-run --config "$CFG" --bundle "$DEST" --manifest-sha256 "$SHA"
```

After reviewing the values, the warehouse command for an authorized trial is

```sh
python3 scripts/cloud_smoke.py --execute --config "$CFG" --bundle "$DEST" --manifest-sha256 "$SHA"
```

It verifies the job's configuration digest, tags the session with
`MarketLake/PID`, creates missing objects and stages only the three Parquet
files. It requires exact values before and after inserting versioned rows.
A successful receipt includes the final pointer read's query ID. Save the
other query IDs through query history using the tag. Record warehouse size,
elapsed time, credits, compute, storage and transfer costs separately.

## Recovery and cleanup checklist

On the correction candidate, use the warehouse command with these options
in order. Keep the same configuration and SHA. Inspect the control row and
all three current views after each attempt.

| Attempt | Expected observation |
|---|---|
| Append `--fail-at after_load` | The process reports an interruption. The parent remains active with volume 30 and VWAP 100.66666667. |
| Append `--fail-at after_switch` | The client reports lost acknowledgement after commit. The child is visible with volume 10 and VWAP 102.00000000. |
| Retry without a failure option | The ID, manifest hash and rows match. No new rows are inserted. |

Capture counts for each publication, including zero quotes on this example.
If a parent differs, stop and investigate the current version. Do not force
the pointer backwards. For a multi-query analysis read the active ID once
and filter every versioned table by it using the appropriate reader role.

Append `--cleanup-stage` to the dry run to preview the three exact object
paths. Only after verifying the inventory and retaining the receipts, append
it to the authorized warehouse command to remove those staged files. It
leaves published history, schemas, volume files and compute intact. Check
the stage listing, confirm shutdown, review the isolated run directories
and apply the agreed retention plan. Keep a scoped cleanup receipt. Never
drop a shared schema or delete a whole volume for this exercise.

[Volume access](https://docs.databricks.com/aws/en/volumes/) ·
[Files client](https://databricks-sdk-py.readthedocs.io/en/latest/workspace/files/files.html) ·
[PUT](https://docs.snowflake.com/en/sql-reference/sql/put) ·
[COPY INTO](https://docs.snowflake.com/en/sql-reference/sql/copy-into-table)
