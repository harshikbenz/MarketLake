"""Local immutable snapshots, exact validation and a single control pointer."""

import json
import os
import re
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import Any

import duckdb
from pyspark.sql import DataFrame, SparkSession

from .gold import TABLES
from .manifests import canonical, digest
from .synthetic import DAY_NS

Document = dict[str, Any]


def atomic_json(path: Path, obj: Document) -> None:
    with NamedTemporaryFile(dir=path.parent, delete=False) as tmp:
        tmp.write(canonical(obj))
        tmp.flush()
        os.fsync(tmp.fileno())
    os.replace(tmp.name, path)


def control(root: Path) -> Document:
    path = root / "control.json"
    if path.exists():
        return dict(json.loads(path.read_bytes()))
    return {
        "active": None,
        "approved": {},
        "processed": [],
        "pending": [],
        "queue": {},
        "running": None,
    }


def read_snapshot(root: Path, publication: str) -> Document:
    """Only approved IDs are accessible. Check the manifest before trusting its hashes."""
    state = control(root)
    pid = state["active"] if publication == "current" else publication
    if not pid or pid not in state["approved"] or not re.fullmatch("[0-9a-f]{32}", pid):
        raise ValueError("unknown publication")
    directory = root / "publications" / pid
    raw = (directory / "manifest.json").read_bytes()
    if digest(raw) != state["approved"][pid]:
        raise ValueError("corrupt manifest")
    manifest = dict(json.loads(raw))
    if manifest["publication_id"] != pid or manifest["validation"] != "PASSED":
        raise ValueError("publication failed validation")
    for name in TABLES:
        if (
            digest((directory / f"{name}.parquet").read_bytes())
            != manifest["exports"][name]["sha256"]
        ):
            raise ValueError(f"corrupt export: {name}")
    return manifest


def write_gold(
    frames: dict[str, DataFrame], directory: Path, parent: Path | None, days: list[int]
) -> None:
    """Only aggregate changed days. Copy untouched parent rows into a self-contained version."""
    from pyspark.sql import functions as f

    for name, frame in frames.items():
        if parent is not None:
            prior = frame.sparkSession.read.parquet(str(parent / f"{name}.parquet"))
            prior = prior.where(~f.col("day_bucket").isin(days)).drop("publication_id")
            frame = frame.unionByName(prior)
        ordered = ["venue", "instrument_id", "day_bucket"]
        if name != "daily":
            ordered.append("minute_bucket")
        (
            frame.withColumn("publication_id", f.lit(directory.name))
            .coalesce(1)
            .sortWithinPartitions(*ordered)
            .write.format("delta")
            .save(str(directory / name))
        )


def export_table(spark: SparkSession, directory: Path, name: str) -> Document:
    """Read committed Delta version zero, including empty tables, through the Delta reader."""
    frame = spark.read.format("delta").option("versionAsOf", 0).load(str(directory / name))
    path = directory / f"{name}.parquet"
    temp = directory / f"extract-{name}"
    frame.coalesce(1).write.parquet(str(temp))
    (part,) = temp.glob("*.parquet")
    part.rename(path)
    unit = "day_bucket" if name == "daily" else "minute_bucket"
    factor = DAY_NS if name == "daily" else DAY_NS // 1440
    with duckdb.connect() as db:
        db.read_parquet(str(path)).create_view("output_rows")
        row = db.execute(f"SELECT count(*),min({unit}),max({unit}) FROM output_rows").fetchone()
        if row is None:
            raise ValueError("missing export metrics")
        count, start, end = row
        if db.execute(f"""SELECT 1 FROM output_rows GROUP BY venue,instrument_id,{unit}
                          HAVING count(*)>1 LIMIT 1""").fetchone():
            raise ValueError("duplicate Gold key")
        if db.execute(
            "SELECT 1 FROM output_rows WHERE publication_id IS DISTINCT FROM ? LIMIT 1",
            [directory.name],
        ).fetchone():
            raise ValueError("mixed publications")
    return {
        "rows": count,
        "sha256": digest(path.read_bytes()),
        "min_ts_ns": None if start is None else start * factor,
        "max_ts_ns": None if end is None else end * factor,
    }


def validate_daily(directory: Path) -> None:
    """Independent reduction of the minute export, including missing or extra days."""
    with duckdb.connect() as db:
        for name in ("minutes", "daily"):
            db.read_parquet(str(directory / f"{name}.parquet")).create_view("bars_" + name)
        diff = db.execute("""
            WITH rollup AS (
              SELECT venue, instrument_id, day_bucket, count(*) active_minutes,
                sum(volume) volume, sum(notional) notional, sum(trade_count) trade_count,
                first("open" ORDER BY minute_bucket) opening, max(high) high, min(low) low,
                last("close" ORDER BY minute_bucket) closing
              FROM bars_minutes GROUP BY venue, instrument_id, day_bucket
            )
            SELECT 1 FROM rollup r FULL OUTER JOIN bars_daily d USING(venue,instrument_id,day_bucket)
            WHERE r.active_minutes IS DISTINCT FROM d.active_minutes
               OR r.volume IS DISTINCT FROM d.volume OR r.notional IS DISTINCT FROM d.notional
               OR r.trade_count IS DISTINCT FROM d.trade_count
               OR r.opening IS DISTINCT FROM d."open" OR r.closing IS DISTINCT FROM d."close"
               OR r.low IS DISTINCT FROM d.low OR r.high IS DISTINCT FROM d.high LIMIT 1
        """).fetchone()
        if diff:
            raise ValueError("daily rollup mismatch")


def compare_full(directory: Path, rebuilt: dict[str, DataFrame]) -> None:
    for name, frame in rebuilt.items():
        exported = frame.sparkSession.read.parquet(str(directory / f"{name}.parquet"))
        actual = exported.select(*frame.columns)
        if actual.exceptAll(frame).take(1) or frame.exceptAll(actual).take(1):
            raise ValueError(f"full rebuild mismatch: {name}")


def health(root: Path) -> Document:
    """Return current approval, freshness, unfinished work and the oldest queued age."""
    import time

    state = control(root)
    queue = list(state["queue"].values())
    now = time.time_ns()
    active = read_snapshot(root, "current") if state["active"] else None
    return dict(
        publication_id=state["active"],
        latest_approval=state.get("tip", state["active"]),
        interrupted_or_running=state["running"],
        unpublished_batches=len(state["pending"]),
        queued_records=sum(q["rows"] for q in queue),
        oldest_queue_age_ns=max((now - q["since_ns"] for q in queue), default=0),
        publication_age_ns=now - active["available_at_ns"] if active else None,
    )


def switch_snapshot(root: Path, target: str, expected: str, reason: str) -> Document:
    """Move the local reader pointer and its audit record together. Leave Delta history intact."""
    import fcntl
    import time

    if not reason.strip() or target == "current" or not expected:
        raise ValueError("explicit target, expected ID and reason required")
    with (root / "writer.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        state = control(root)
        if state["running"] or state["pending"] or state["queue"]:
            raise ValueError("finish interrupted or pending work before rollback")
        if state["active"] != expected:
            raise ValueError("stale active publication")
        if target == expected:
            raise ValueError("publication already active")
        read_snapshot(root, target)
        tip = state.setdefault("tip", expected)
        entry = dict(
            action="RESTORE" if target == tip else "ROLLBACK",
            previous=expected,
            target=target,
            reason=reason.strip(),
            at_ns=time.time_ns(),
        )
        state.setdefault("switches", []).append(entry)
        state["active"] = target
        atomic_json(root / "control.json", state)
        return entry


def export_snapshot(root: Path, publication: str, destination: Path) -> Document:
    """Make an independent, verified four-file copy. Never overwrite an existing directory."""
    from shutil import copyfile
    from tempfile import TemporaryDirectory

    manifest = read_snapshot(root, publication)
    source = root / "publications" / manifest["publication_id"]
    if destination.exists() or destination.is_symlink():
        raise FileExistsError(destination)
    destination.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=destination.parent) as tmp:
        staged = Path(tmp) / "bundle"
        staged.mkdir()
        for name in TABLES:
            path = staged / f"{name}.parquet"
            copyfile(source / path.name, path)
            if digest(path.read_bytes()) != manifest["exports"][name]["sha256"]:
                raise ValueError("copy differs from approved export")
        copyfile(source / "manifest.json", staged / "manifest.json")
        if (
            digest((staged / "manifest.json").read_bytes())
            != control(root)["approved"][source.name]
        ):
            raise ValueError("copy differs from approved manifest")
        staged.rename(destination)
    return manifest
