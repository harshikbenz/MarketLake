# Reproduction and verification

Run commands at the repository root on macOS or Linux with Make. For the offline
path run `make test demo` on Python 3.11 or 3.12. To select another interpreter use
`make PYTHON=python3.11 test demo`. No JVM is involved in those commands.

## Integration environment

Use a 64-bit Java 17 JDK on PATH with JAVA_HOME set and CPython 3.11 for parity
with the Linux integration job. The initial setup needs Python and Maven network
access. Keep the virtual environment active. JAVA_HOME must refer to the JDK root.

```sh
python3.11 -m venv .venv
. .venv/bin/activate
java -version
python -m pip install -r requirements.lock
python -m pip check
make check
export MARKETLAKE_DELTA_JARS="$(bash scripts/delta_jars.sh)"
make runtime
```

The [probe](../scripts/runtime_probe.py) validates the three JSON Schema documents,
checks the event lines, writes a typed subset into a temporary Delta table, pins
version zero and selects visible revisions by descending rank. It exports aggregate
Parquet, inspects scale through Arrow and checks exact volume and notional in DuckDB.
Use a normal interpreter with assertions enabled. This small compatibility check
assumes unique revisions. It cannot certify production merging or crash recovery.
The installer verifies both pinned JVM artifacts before Spark starts. A Maven timeout is an environment
failure. Never replace a failed engine test with a Python pass.

[Runtimes](https://docs.delta.io/releases/) · [Delta setup](https://docs.delta.io/quick-start/)
· [decimal rounding](https://docs.python.org/3/library/decimal.html)
· [JSON Schema](https://json-schema.org/draft/2020-12)

## V1 cross-system verification

The full local target needs the setup above, PostgreSQL server binaries
and Docker Compose on a local Unix socket. Run as an ordinary OS user.
Set `PG_BINDIR` to the directory containing `pg_ctl` and `initdb` if
`pg_config --bindir` points elsewhere. The Docker build needs access to
its base images and dependency downloads. No hosted account is required.

```sh
make verify-v1 RUN_DIR=work/v1-01
```

Use a new path for each invocation. It runs the developer and research
checks, [standalone publication](phase-6.md), [loss drill](phase-9.md),
[recovery](recovery-demo.md), [database comparison](phase-7.md) and
[Airflow schedule](phase-8.md). The runners own temporary services and
leave reports under the specified directory. After a successful run,
recheck the reports without restarting services.

```sh
PYTHONPATH=src python3 scripts/verify_v1.py engine work/v1-01
PYTHONPATH=src python3 scripts/verify_v1.py schedule work/v1-01
```

Expect 57,620 warehouse rows and 2,880 feature checks for the first
exercise. The second finishes with 2,880 minutes, two daily bars and
2,880 quote summaries. CI splits these exercises across independent
Linux runners. The longer [public replay and full refresh](release.md)
and [million-event scale study](phase-9.md) are separate commands.
The archived reports contain no source data or service credentials.

## Original evaluation plan

Freeze code, input manifests, seeds, hardware and versions. Start with 10 instruments,
two UTC days and 100,000 events. The five-minute and 4 GB targets are hypotheses.
Extend to five million over 20 instruments and 30 days if resources permit.
For each size, compare full refresh with incremental repair of the same end snapshot.
Hold partitions, compute and source changes fixed. Compare date layouts separately.
Require exact equality before interpreting speed. Keep cold and warm results separate,
repeat runs, record raw samples and median/range. Retain elapsed time, throughput,
peak process-tree memory, storage, file counts, scan and shuffle bytes, plans and
query latency. Include failed trials. Report cloud idle, transfer and compute usage
separately. Public history can test parsing and bar reconstruction. Generated
corrections test failure policy under known inputs. Neither demonstrates trading value.

## Phase 1 workflows

```sh
make generate inspect
# After installing the integration environment described above
make ingest
make integration
make audit-replay
```

The default [configuration](../configs/local.json) generates 100,000 deterministic
records. generate creates work/input/manifest.json. inspect shows decisions for
that input in isolation. ingest writes Bronze, Silver, quarantine and dq_batch
under work/lake. An invalid manifest raises an exception before writes. Exit 2
after a completed ingestion means a quality block. To ingest another verified
batch into the same lake use the following form with its path.

```sh
PYTHONPATH=src python -m marketlake.cli run --backend local --manifest work/input/manifest.json
```

The [integration suite](../tests/delta_ingestion.py) uses temporary directories.
The separate [replay audit](../scripts/replay_audit.py) submits the default
fixture three times, compares all columns in both directions with version zero
using EXCEPT ALL, then checks key and total counts. It is deliberately outside
routine CI. Avoid running its full workload on a memory-constrained machine.

On machines with preinstalled Delta JVM dependencies, set MARKETLAKE_DELTA_JARS
to the comma-separated absolute paths of delta-spark_2.12-3.3.1.jar and
delta-storage-3.3.1.jar. This option loads those jars on the local driver
classpath. Without it Spark resolves the packaged Maven dependencies. Use Java
17 and ensure the Python environment on PATH matches the Make targets.

## Reproducible Spark startup

The first Phase 2 workflow failed before the JVM started because the default
Ivy resolver did not find Delta Spark 3.3.1. CI now uses the same two JVM
artifacts as the verified local run. The [download script](../scripts/delta_jars.sh)
checks pinned SHA-256 values before returning their paths. From the root use

```sh
jars="$(bash scripts/delta_jars.sh)" && MARKETLAKE_DELTA_JARS="$jars" make runtime integration gold-test
```

The first invocation requires Maven access. A cached file that fails verification
must be replaced with a verified copy. Never skip the digest check.

## Phase 4 verification

The [research runbook](research.md) explains the SQL parameters, independent
archive download, offline rerun and output directories. Run `make research-test`
for four research query tests and one financial feature test. The existing offline suite now includes small archive
tests without network access. The engine job also executes a 100,000-event
reproduction against pinned logical hashes. Timings vary by host and never
decide whether correctness passes. See the [measurement report](performance.md).

## Phase 5 release verification

Use the [ten-minute demo](recovery-demo.md) for a small presentation.
For the full local sequence, see [audit-local](release.md). CI also runs
the small recovery demo, including a verified export and an audited rollback.
The longer paired experiment and external archive checks are retained as
local evidence. They run separately from network-independent CI fixtures.

## Use standalone workers on your own manifests

The [cluster check](phase-6.md) has a fixed reference input. The main CLI
also accepts `--backend standalone` for `run`, `publish` and `backfill`.
By default two one-core workers run on the same machine. Set `--workers 1`
to try a single worker. Use a new log directory for each command and reuse
the lake directory to advance a single history. The [recovery demo](recovery-demo.md)
can supply the three small input manifests.

```sh
export MARKETLAKE_DELTA_JARS="$(bash scripts/delta_jars.sh)"
export PYTHONPATH=src
make recovery-demo RUN_DIR=work/phase7-demo
for batch in initial correction withdrawal
do
  python3 -m marketlake.cli publish --backend standalone --workers 2 \
    --manifest "work/phase7-demo/$batch/manifest.json" \
    --cluster-dir "work/cli-$batch" --lake work/cli-lake || exit 1
done
python3 -m marketlake.cli backfill --backend standalone --workers 1 \
  --from 2025-01-01 --to 2025-01-01 \
  --cluster-dir work/cli-backfill --lake work/cli-lake
python3 -m marketlake.cli snapshot --publication current --lake work/cli-lake
```

The example starts fresh Spark services for each command. The history
survives because the publications and log directories are separate.
Inspect `services/master.log` for the worker assignments and `events` for
task history. A one-file job or a replay can legitimately leave an
executor idle. Only the fixed reference workload requires every worker to
contribute. The [PostgreSQL test](phase-7.md) uses the separate output
of the 100,000-event cluster check alongside the recovery demo.
