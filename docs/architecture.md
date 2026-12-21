# Architecture and design decisions

## V1 data path

```mermaid
flowchart TD
    T["Airflow UTC schedule"] --> H["Validate both feeds"]
    H --> F["Pinned manifest and files"]
    U["Local CLI"] --> F
    F --> B[Bronze physical rows]
    B --> Q[Quarantine and batch accounting]
    B --> S[Silver revision history]
    S --> V[Visible events at cutoff]
    D[Instrument history] --> V
    V --> G[Gold bars and quality]
    G --> P[Immutable Parquet publication]
    P --> L[DuckDB verification]
    P --> C[PostgreSQL candidate]
    P -.-> O[Optional Snowflake adapter]
    C --> R[Exact reconciliation]
    R --> A[Active publication pointer]
    A --> X["SQL readers"]
    A --> J["Verify counts and record outcome"]
```

**Phase 0** has a pure Python contract checker and a one-minute oracle. A separate
runtime probe writes and reads temporary Delta data. The diagram shows the implemented V1 pipeline.
**Phase 1** persists Bronze, quarantine, Silver revision history and dq_batch
as separate Delta tables. The [ingestion contract](ingestion.md) describes
the single-writer assumption. The ingestion-only command produces a
provisional current view. Publication requires the separate approval step. The CLI owns configuration, intake owns row decisions, and the
lake module owns Spark joins, merges and quality aggregation.
The oracle stays independent of Spark so a shared window bug cannot certify itself.

## Standalone execution on one machine

[Phase 6](phase-6.md) adds a loopback master, one or two worker JVMs and
one executor per worker. The driver retains the file lock and publishes once.
Executors share the same absolute paths and Python environment. Cluster
tasks perform Delta I/O, sorting, aggregation and Python decimal calculations.
Manifest parsing, record classification and some validation remain bounded
driver work. This topology tests process boundaries on one filesystem.
It offers no protection against a host failure.

## What Airflow and PostgreSQL guarantee

The [daily DAG](../jobs/airflow/marketlake_daily.py) runs validate, publish,
serve and verify for one UTC interval at a time. [Freshness](../src/marketlake/scheduling.py)
checks the latest in-session trade and quote separately. A lag above five
minutes blocks the demonstration feed. This check can miss a silent
instrument when another instrument is still updating. The [task command](../scripts/daily_task.py)
passes immutable IDs between stages. A changed ready marker cannot redirect
a running task to new input. A held batch or unhealthy lake stops serving.

The [publisher](../src/marketlake/postgres.py) locks the singleton active
row. A new publication must name the active parent. It copies the tables,
reads them back, compares canonical values and conditionally advances the
pointer within one transaction. A retry of the active ID must match both
metadata and data. A transaction can commit even if the client sees an
error. Never infer rollback from a lost response.

The [SQL schema](../sql/postgres/schema.sql) keeps old versions. The
current views join the active pointer. The financial feature view covers
**all** versions. Pin one ID and filter on `known_at_ns` before joining
a decision. Windows partition by publication, venue and instrument.
Features are eligible no earlier than the later of lake approval and
minute end. An external application's actual receipt may be later.
The project does not measure historical delivery latency.

## Execution and failure boundaries

1. A local CLI or thin Databricks job selects configuration and manifest. Validate
   paths, versions, hashes, counts and namespace. The source adapter owns units.
   Spark owns the transforms in both environments. Start unpartitioned and measure
   date partitioning before adoption. Partitioning by symbol can create many tiny files.
2. A single writer advances DISCOVERED → BRONZE_DONE → SILVER_DONE → GOLD_DONE →
   EXPORTED → PUBLISHED. Record run, start/end, attempts, input hashes, table versions,
   lineage and affected-day reasons. On failure append FAILED. Verify committed outputs
   before skipping stages. Each Delta table commits independently.
3. Resolve revisions, rebuild touched days and check counts and invariants. Store a
   manifest with immutable table versions, parent, batch IDs, checksums, bounds, code
   and config digests. Retain revision archives and exports beyond Delta history.
4. Export only curated tables. The core target is PostgreSQL. The optional
   Snowflake route uses a named internal stage. Load verified Parquet rows
   into a versioned candidate. Reject duplicate business keys. Compare sorted typed
   values against the export. Canonical rows use UTF-8 JSON arrays in schema order,
   null, integer nanoseconds and fixed-scale price strings, one LF per row. For large
   data compare partition counts and SHA-256 first, then inspect row differences.
5. Initialize one control row. After validation, update it in a short transaction
   conditional on the expected parent. Require exactly one changed row. On lost
   acknowledgement read back the active ID and hashes. Readers pin a publication
   across queries. Rollback points to a previously validated ID with an audit entry.

A single active pointer makes publication cheap and preserves old queries at the
cost of extra storage. It provides no transaction spanning two systems. Multi-writer
deployment would require coordination beyond the chosen single writer.

## Boundaries

Python contracts own validation. The ingestion, transformation, orchestration, export and
adapter modules own acquisition, domain computations, retries, canonical
encoding and platform I/O respectively. Carry stable keys across boundaries. Pass
credentials through client authentication only. Record run IDs and counts without
secrets. Keep the reference fixtures small and generated archives out of Git.

## Phase 2 implementation

The [managed local publisher](../src/marketlake/pipeline.py) now implements
the path through immutable Gold and the local verification mirror. A bounded
POSIX writer owns one research root. The control record binds accepted IDs
to manifest hashes. Use [read_snapshot](../src/marketlake/snapshots.py)
before accessing exports. The [runbook](gold.md) details ledger events,
scope, policy and recovery. The warehouse path is described below.

## Phase 3 implementation

The [bounded job](../jobs/databricks/smoke.py) builds a fresh history from
all supplied inputs. A run-specific directory separates its files from local
publication state. The client [checks the bundle](../src/marketlake/bridge.py)
and [publishes](../src/marketlake/warehouse.py) through temporary tables.
Setup and uploads precede the transaction. Version inserts, exact read-back
and the conditional pointer switch share the transaction. Retrying an active
ID checks its hash and stored values. A different parent stops the load.
The runbook covers [operational boundaries](cloud.md). Live SQL, provider
permissions and recovery remain unverified. Local rollback is available via the Phase 5 CLI.
See [the PostgreSQL exercise](phase-7.md) for the verified V1 warehouse path.

## Phase 4 implementation

The [SQL runner](../src/marketlake/research.py) binds one explicitly selected
approved publication to local DuckDB views. The change query adds a second
verified ID. The persisted daily panel includes both cutoff and availability.
Public spot verification uses a separate temporary lake per day, with BTC
prices and integer volume units. Only synthetic USD publications reach the
research runner. [Performance experiments](performance.md) create separate
single-writer roots and keep Spark event logs outside the managed snapshots.

## Phase 5 · Publication and attempt identity

The [identity function](../src/marketlake/identity.py) reads a pinned Silver
version. It orders SHA-256 tokens of typed revision content, excluding the
first receipt and ingestion clocks, and binds them to the schema, catalog and
transformation signature. Local and workspace jobs share the implementation.
Run-specific lineage and approval manifests still capture execution metadata.
A new revision is part of history even if its visible bar happens to match.
A duplicate that leaves the logical history unchanged is a publication no-op.

The writer builds under attempts/RUN/ID, moves complete files into
publications/ID, then replaces the control record. A pre-approval interruption
can leave a directory with no approval. A retry moves that directory aside.
Each attempt has its own ledger ID. The publisher and reader switch use the
same nonblocking writer lock. Rolling back selects an older approval and
preserves the newest one. Restore it before advancing the data history.
See the [recovery exercise](recovery-demo.md) for observed states.
