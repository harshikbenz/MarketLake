"""Fresh bounded smoke run and paired correction experiment. No cloud or downloads."""

import argparse
import importlib.metadata
import json
import os
import platform
import resource
import shutil
import statistics
import subprocess
import sys
import time
from collections import defaultdict
from decimal import localcontext
from pathlib import Path

import duckdb
from audit_gold import check

from marketlake.engine import local_session
from marketlake.gold import TABLES
from marketlake.manifests import canonical, decode, digest, validate_manifest, write_batch
from marketlake.pipeline import publish
from marketlake.research import query
from marketlake.snapshots import health
from marketlake.synthetic import generate


def usage(folder):
    files = [p.stat().st_size for p in folder.rglob("*") if p.is_file()]
    return {"files": len(files), "bytes": sum(files)}


def stages(root, pid):
    entries = [json.loads(line) for line in (root / "ledger.jsonl").read_bytes().splitlines()]
    run = json.loads((root / "publications" / pid / "lineage.json").read_bytes())["run_id"]
    entries = [r for r in entries if r["run"] == run]
    return {
        b["stage"]: round((b["observed_ns"] - a["observed_ns"]) / 1e9, 6)
        for a, b in zip(entries, entries[1:], strict=False)
    }


def metrics(logs, *, by_executor=False):
    # Spark task metrics are physical I/O counters, including repeated work.
    totals = defaultdict(lambda: defaultdict(int))
    groups = {}
    for log in logs.iterdir():
        if not log.is_file() or log.name.startswith("."):
            continue
        with log.open() as f:
            for line in f:
                event = json.loads(line)
                if event["Event"] == "SparkListenerJobStart":
                    for stage in event["Stage IDs"]:
                        groups[stage] = (event.get("Properties") or {}).get(
                            "spark.jobGroup.id", "other"
                        )
                elif event["Event"] == "SparkListenerTaskEnd":
                    m = event.get("Task Metrics", {})
                    g = totals[groups.get(event["Stage ID"], "other")]
                    if by_executor:
                        if event["Task End Reason"]["Reason"] != "Success":
                            raise ValueError("unexpected task failure in timing run")
                        executor = event["Task Info"]["Executor ID"]
                        counts = g.setdefault("executors", defaultdict(int))
                        counts[executor] += 1
                    g["tasks"] += 1
                    g["executor_cpu_ns"] += m.get("Executor CPU Time", 0)
                    g["executor_run_ms"] += m.get("Executor Run Time", 0)
                    g["peak_task_execution_bytes"] = max(
                        g["peak_task_execution_bytes"], m.get("Peak Execution Memory", 0)
                    )
                    g["disk_spill_bytes"] += m.get("Disk Bytes Spilled", 0)
                    g["memory_spill_bytes"] += m.get("Memory Bytes Spilled", 0)
                    g["input_bytes"] += m.get("Input Metrics", {}).get("Bytes Read", 0)
                    g["shuffle_write_bytes"] += m.get("Shuffle Write Metrics", {}).get(
                        "Shuffle Bytes Written", 0
                    )
                    read = m.get("Shuffle Read Metrics", {})
                    g["shuffle_read_bytes"] += sum(
                        read.get(k, 0) for k in ("Local Bytes Read", "Remote Bytes Read")
                    )
    return totals


def peak():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * (
        1 if sys.platform == "darwin" else 1024
    )


def identity(folder):
    with duckdb.connect() as db:
        result = {}
        for table in TABLES:
            db.read_parquet(str(folder / (table + ".parquet"))).create_view("t")
            rows = db.execute("SELECT * EXCLUDE(publication_id) FROM t ORDER BY ALL").fetchall()
            result[table] = {
                "rows": len(rows),
                "sha256": digest(json.dumps(rows, default=str, separators=(",", ":")).encode()),
            }
    return result


def equal(left, right):
    with duckdb.connect() as db:
        for table in TABLES:
            for name, folder in [("a", left), ("b", right)]:
                db.read_parquet(str(folder / (table + ".parquet"))).project(
                    "* EXCLUDE(publication_id)"
                ).create_view(name, replace=True)
            if db.execute(
                "(FROM a EXCEPT ALL FROM b) UNION ALL (FROM b EXCEPT ALL FROM a) LIMIT 1"
            ).fetchone():
                raise ValueError("result mismatch: " + table)


def smoke(spark, base, source, report, start):
    root = base / "smoke"
    sc = spark.sparkContext
    sc.setJobGroup("smoke", "initial 100k publication")
    meta = publish(spark, root, source)
    elapsed = time.perf_counter() - start
    pid = meta["publication_id"]
    folder = root / "publications" / pid
    report["smoke"] = dict(
        manifest=meta,
        setup_to_approval_s=elapsed,
        rows_per_s=100000 / elapsed,
        python_peak_rss_bytes=peak(),
        storage=usage(root),
        stages_s=stages(root, pid),
    )
    sc.setJobGroup("verify", "validation and replay")
    quality = spark.read.format("delta").load(str(root / "tables/dq_batch")).first().asDict()
    if quality["accepted"] != 100000 or quality["physical"] != 100000:
        raise ValueError("unexpected row quality")
    if any(publish(spark, root, source) != meta for _ in range(2)):
        raise ValueError("replay changed publication")
    batch = validate_manifest(source)
    with localcontext() as context:
        context.prec = 64
        oracle = check(batch.files[0].lines(), folder)
    panel = base / "panel.parquet"
    available = meta["available_at_ns"]
    with duckdb.connect() as db:
        if query(db, root, pid, "panel", cutoff=available - 1).fetchone() is not None:
            raise ValueError("look-ahead")
        query(db, root, pid, "panel", cutoff=available).write_parquet(str(panel))
        actual = db.read_parquet(str(panel)).order("venue,instrument_id,day_bucket").fetchall()
        # check() independently rebuilt each daily value from raw events. Verify the
        # persisted panel against those certified rows plus every metadata column.
        expected = [
            (pid, available, available, "unadjusted", "USD", *row)
            for row in db.execute(
                """SELECT venue,instrument_id,day_bucket,"open",high,low,"close",volume,notional,
            trade_count,active_minutes,vwap FROM read_parquet(?) ORDER BY 1,2,3""",
                [str(folder / "daily.parquet")],
            ).fetchall()
        ]
        if actual != expected or len(actual) != 20:
            raise ValueError("daily panel mismatch")
        schema = {t: db.read_parquet(str(folder / (t + ".parquet"))).dtypes for t in TABLES}
        schemas = {
            t: dict(
                zip(
                    db.read_parquet(str(folder / (t + ".parquet"))).columns,
                    map(str, types),
                    strict=True,
                )
            )
            for t, types in schema.items()
        }
    report["smoke"].update(
        quality=quality,
        health=health(root),
        submissions=3,
        independent_audit=oracle,
        logical=identity(folder),
        schemas=schemas,
        panel={"rows": len(actual), "sha256": digest(panel.read_bytes()), "first_row": actual[0]},
    )
    print("smoke passed", round(elapsed, 2), flush=True)


def paired(spark, base, source, report):
    rows = validate_manifest(source).files[0].data.splitlines()[:-1]
    revised = decode(rows[0])
    revised.update(
        revision=1,
        trade_price="123.45",
        received_ts_ns=int(revised["event_ts_ns"]) + 60_000_000_000,
    )
    new = canonical(revised)
    initial = write_batch(base / "initial", rows)
    change = write_batch(base / "correction", [new])
    full = write_batch(base / "complete", [*rows, new])
    del rows
    sc = spark.sparkContext
    sc.setJobGroup("prepare", "prior version")
    parent = base / "prior"
    original = publish(spark, parent, initial)
    samples = []
    reference = None
    for iteration in range(3):
        kinds = ["full", "incremental"]
        if iteration % 2:
            kinds.reverse()
        for method in kinds:
            label = f"{method}-{iteration}"
            root = base / label
            incremental = method == "incremental"
            if incremental:
                shutil.copytree(parent, root)
            sc.setJobGroup(label, label)
            start = time.perf_counter()
            meta = publish(spark, root, change if incremental else full)
            elapsed = time.perf_counter() - start
            pid = meta["publication_id"]
            folder = root / "publications" / pid
            lineage = json.loads((folder / "lineage.json").read_bytes())
            if len(lineage["days"]) != (1 if incremental else 2):
                raise ValueError("unexpected day count")
            if reference is None:
                reference = folder
            else:
                equal(reference, folder)
                if pid != reference.name:
                    raise ValueError("equal histories received different publication IDs")
            if incremental:
                with duckdb.connect() as db:
                    diff = query(
                        db, root, pid, "changes", before=original["publication_id"]
                    ).fetchall()
                    if len(diff) != 1 or diff[0][5] != "changed" or diff[0][-2] == diff[0][-1]:
                        raise ValueError("correction did not change exactly one minute")
            samples.append(
                dict(
                    trial=label,
                    seconds=elapsed,
                    stages_s=stages(root, pid),
                    publication_id=pid,
                    batches=meta["batch_ids"],
                    days=lineage["days"],
                    export=usage(folder),
                )
            )
            print(label, round(elapsed, 2), flush=True)
    report["paired"] = dict(
        samples=samples,
        logical=identity(reference),
        median_s={
            m: statistics.median(r["seconds"] for r in samples if r["trial"].startswith(m))
            for m in kinds
        },
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("base", type=Path)
    parser.add_argument("--smoke-only", action="store_true")
    args = parser.parse_args()
    base = args.base
    if not os.environ.get("MARKETLAKE_DELTA_JARS"):
        raise ValueError("provide cached Delta jars for offline reproduction")
    base.mkdir(parents=True, exist_ok=False)
    config = json.loads(Path("configs/local.json").read_bytes())
    report = dict(
        config=config,
        platform=platform.system(),
        machine=platform.machine(),
        cpus=os.cpu_count(),
        runtime={
            p: importlib.metadata.version(p)
            for p in ("pyspark", "delta-spark", "duckdb", "pyarrow")
        },
        python=platform.python_version(),
        timezone="UTC",
        master="local[2]",
        base_revision=subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
        source_hashes={
            str(p): digest(p.read_bytes())
            for p in [
                Path("requirements.lock"),
                Path(__file__).relative_to(Path.cwd()),
                Path("scripts/audit_gold.py"),
                Path("scripts/layout.py"),
                Path("scripts/reproduce.py"),
                *sorted(Path("sql/research").glob("*.sql")),
            ]
        },
    )
    logs = (base / "logs").resolve()
    logs.mkdir()
    start = time.perf_counter()
    source = write_batch(base / "input", generate(config))
    report["generation_s"] = time.perf_counter() - start
    os.environ["MARKETLAKE_EVENT_LOG"] = logs.as_uri()
    spark = local_session()
    spark.sparkContext.setLogLevel("ERROR")
    report["spark_start_s"] = time.perf_counter() - start - report["generation_s"]
    report["java"] = spark.sparkContext._jvm.java.lang.System.getProperty("java.version")
    try:
        smoke(spark, base, source, report, start)
        if not args.smoke_only:
            paired(spark, base, source, report)
    finally:
        spark.stop()
    report["spark_task_metrics"] = metrics(logs)
    report["experiment_python_peak_rss_bytes"] = peak()
    (base / "report.json").write_text(json.dumps(report, default=str, indent=2) + "\n")


if __name__ == "__main__":
    main()
