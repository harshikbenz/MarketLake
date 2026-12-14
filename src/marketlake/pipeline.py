"""Single-writer local pipeline. No Snowflake side effects."""

import fcntl
import time
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from delta.tables import DeltaTable
from pyspark.sql import SparkSession

from .dimensions import CATALOG, catalog, with_symbols
from .gold import TABLES, affected_days, aggregate
from .identity import publication_id, transform_signature
from .lake import current, process_batch, unresolved
from .manifests import _create, canonical, digest, validate_manifest
from .snapshots import (
    Document,
    atomic_json,
    compare_full,
    control,
    export_table,
    read_snapshot,
    validate_daily,
    write_gold,
)


def _archive(root: Path, source: Path) -> str:
    batch = validate_manifest(source)
    archive = root / "sources" / batch.batch_id
    archive.mkdir(parents=True, exist_ok=True)
    for file in batch.files:
        _create(archive / file.path, file.data)
    saved = archive / "manifest.json"
    _create(
        saved,
        canonical(
            {
                "schema_version": 1,
                "files": [
                    {"path": f.path, "sha256": f.sha256, "rows": f.rows} for f in batch.files
                ],
            }
        ),
    )
    if validate_manifest(saved).batch_id != batch.batch_id:
        raise ValueError("manifest changed during archive")
    return batch.batch_id


def _versions(spark: SparkSession, lake: Path) -> dict[str, int]:
    versions = {}
    for name in ("bronze", "silver", "quarantine", "dq_batch"):
        path = str(lake / name)
        if DeltaTable.isDeltaTable(spark, path):
            latest = DeltaTable.forPath(spark, path).history(1).first()
            if latest is not None:
                versions[name] = int(latest.version)
    return versions


def _full_check(spark: SparkSession, root: Path, state: Document, out: Path) -> None:
    """Start with only the pinned source bytes in an isolated namespace."""
    with TemporaryDirectory(dir=root) as scratch:
        fresh = Path(scratch)
        for bid in state["processed"]:
            source = root / "sources" / bid / "manifest.json"
            if validate_manifest(source).batch_id != bid:
                raise ValueError("source identity mismatch")
            process_batch(spark, source, fresh, state["limit_ppm"])
        compare_full(out, aggregate(current(spark, fresh)))


def publish(
    spark: SparkSession,
    root: Path,
    source: Path | None = None,
    *,
    rebuild: tuple[date, date] | None = None,
    limit_ppm: int = 1000,
    fail_at: str | None = None,
) -> Document:
    """Submit a manifest or release queued history after an exact full rebuild."""
    if (source is None) == (rebuild is None):
        raise ValueError("choose one manifest or backfill range")
    root.mkdir(exist_ok=True, parents=True)
    with (root / "writer.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        state = control(root)
        data = CATALOG.read_bytes()
        if state.setdefault("catalog_hash", digest(data)) != digest(data):
            raise ValueError("instrument catalog changed, use a fresh namespace")
        _create(root / "instruments.jsonl", data)
        if state.setdefault("limit_ppm", limit_ppm) != limit_ppm:
            raise ValueError("quality limit changed, use a fresh namespace")
        if state.get("tip", state["active"]) != state["active"]:
            raise ValueError("restore the latest approval before writing")
        signature = transform_signature(state["catalog_hash"])
        if state.setdefault("transform", signature) != signature:
            raise ValueError("transform changed, rebuild in a fresh namespace")
        bid = _archive(root, source) if source is not None else None
        operation = bid or "backfill"
        if state["running"] not in (None, operation):
            raise ValueError("retry interrupted operation first")
        if state["active"]:
            read_snapshot(root, "current")
        if bid in state["processed"]:
            if state["pending"]:
                return {"status": "HELD", "pending": state["pending"], "queue": state["queue"]}
            return read_snapshot(root, "current")
        if rebuild and (rebuild[0] > rebuild[1] or not state["processed"]):
            raise ValueError("invalid or empty backfill range")
        if rebuild and state["pending"]:
            # A backfill cannot adjudicate competing prices. Starting it would reserve
            # the retry slot and prevent the higher revision needed to resolve the hold.
            bronze = spark.read.format("delta").load(str(root / "tables" / "bronze"))
            if unresolved(bronze).take(1):
                raise ValueError("resolve conflicting revisions before backfill")
        if (
            rebuild
            and not state["pending"]
            and state.get("checked_range") == [str(d) for d in rebuild]
        ):
            return read_snapshot(root, "current")
        return _run(spark, root, state, bid, rebuild, fail_at)


def _run(
    spark: SparkSession,
    root: Path,
    state: Document,
    bid: str | None,
    rebuild: tuple[date, date] | None,
    fail_at: str | None,
) -> Document:
    lake = root / "tables"
    run_id = uuid4().hex
    pid: str | None = None
    operation = bid or "backfill"
    started = time.time_ns()
    state["attempt"] = state.get("attempt", 0) + 1 if state["running"] else 1
    state["running"] = operation
    atomic_json(root / "control.json", state)
    versions: dict[str, int] = {}

    def mark(stage: str) -> None:
        if stage in ("BRONZE_DONE", "SILVER_DONE"):
            versions.update(_versions(spark, lake))
        with (root / "ledger.jsonl").open("ab") as log:
            log.write(
                canonical(
                    dict(
                        run=run_id,
                        publication_id=pid,
                        stage=stage,
                        operation=operation,
                        batches=state["processed"],
                        started_ns=started,
                        observed_ns=time.time_ns(),
                        versions=versions,
                        attempt=state["attempt"],
                    )
                )
                + b"\n"
            )
        if stage == fail_at:
            raise RuntimeError(f"injected crash: {stage}")

    try:
        mark("DISCOVERED")
        if bid:
            result = process_batch(
                spark,
                root / "sources" / bid / "manifest.json",
                lake,
                state["limit_ppm"],
                checkpoint=mark,
            )
            if result["invalid_rate_block"]:
                raise ValueError("invalid rate exceeded; repair in a new namespace")
            state["processed"].append(bid)
            state["pending"].append(bid)
            if result["backfill"]:
                state["queue"][bid] = {"rows": result["backfill"], "since_ns": started}
            if result["blocked"] or state["queue"]:
                state["running"] = None
                atomic_json(root / "control.json", state)
                mark("HELD")
                return {
                    "status": "HELD",
                    "pending": state["pending"],
                    "queue": state["queue"],
                    "unresolved_keys": result["unresolved_keys"],
                }
        else:
            versions.update(_versions(spark, lake))
        bronze = spark.read.format("delta").load(str(lake / "bronze"))
        days = affected_days(bronze, state["pending"])
        if rebuild:
            lo, hi = [(d - date(1970, 1, 1)).days for d in rebuild]
            if any(d < lo or d > hi for d in days):
                raise ValueError("expand backfill range to include all affected days")
            days = sorted(
                set(days)
                | {
                    r[0]
                    for r in bronze.selectExpr("event_ts_ns DIV 86400000000000 AS day_bucket")
                    .distinct()
                    .collect()
                    if r[0] is not None and lo <= r[0] <= hi
                }
            )
        parent = state["active"]
        pid = publication_id(spark, lake, versions["silver"], state["transform"])
        state["checked_range"] = [str(d) for d in rebuild] if rebuild else None
        if pid == parent:
            existing = read_snapshot(root, pid)
            if rebuild:
                _full_check(spark, root, state, root / "publications" / pid)
            state.update(running=None, pending=[], queue={})
            atomic_json(root / "control.json", state)
            mark("UNCHANGED")
            return existing
        if pid in state["approved"]:
            raise ValueError("unexpected prior publication ID")
        # A failed write never owns the canonical directory. Retain attempts for diagnosis.
        out = root / "attempts" / run_id / pid
        out.mkdir(parents=True)
        previous = root / "publications" / parent if parent else None
        instruments = catalog(spark, lake, (root / "instruments.jsonl").read_bytes())
        versions["instrument_dim"] = 0
        events = with_symbols(current(spark, lake), instruments, started)
        write_gold(aggregate(events, days), out, previous, days)
        versions.update({name: 0 for name in TABLES})
        mark("GOLD_DONE")
        exports = {}
        for name in TABLES:
            exports[name] = export_table(spark, out, name)
            if name == "minutes" and fail_at == "DURING_EXPORT":
                raise RuntimeError("injected crash: DURING_EXPORT")
        validate_daily(out)
        if rebuild:
            _full_check(spark, root, state, out)
        code = {p.name: digest(p.read_bytes()) for p in Path(__file__).parent.glob("*.py")}
        lineage = dict(
            parent=parent,
            run_id=run_id,
            days=days,
            batches=state["pending"],
            reason="validated backfill" if rebuild else "changed identities",
            tables=list(TABLES),
        )
        atomic_json(out / "lineage.json", lineage)
        manifest = dict(
            publication_id=pid,
            parent_id=parent,
            batch_ids=state["processed"],
            table_versions=versions,
            exports=exports,
            code_hash=digest(canonical(code)),
            config_hash=digest(
                canonical(
                    {
                        "limit_ppm": state["limit_ppm"],
                        "timezone": "UTC",
                        "catalog_hash": state["catalog_hash"],
                    }
                )
            ),
            available_at_ns=time.time_ns(),
            validation="PASSED",
        )
        atomic_json(out / "manifest.json", manifest)
        mark("EXPORTED")
        state["approved"][pid] = digest(canonical(manifest))
        state.update(active=pid, tip=pid, running=None, pending=[], queue={})
        if control(root)["active"] != parent:
            raise ValueError("stale publication parent")
        final = root / "publications" / pid
        final.parent.mkdir(exist_ok=True)
        if final.exists():
            # A prior crash after rename but before approval. Never remove evidence.
            final.rename(out.parent / "unapproved")
        out.rename(final)
        if fail_at == "BEFORE_APPROVAL":
            raise RuntimeError("injected crash: BEFORE_APPROVAL")
        atomic_json(root / "control.json", state)
        mark("PUBLISHED")
        return manifest
    except Exception:
        mark("FAILED")
        raise
