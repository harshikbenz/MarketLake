"""Compare two partition keys on ten pinned Silver snapshots with a Gold oracle."""

import argparse
import json
import signal
from functools import reduce
from pathlib import Path
from time import perf_counter

import duckdb
from cluster_check import interrupt
from measure import metrics, peak
from pyspark.sql import DataFrame
from pyspark.sql import functions as f

from marketlake.engine import managed_standalone
from marketlake.manifests import canonical, digest
from marketlake.snapshots import read_snapshot

PARTS = 8


def inputs(days: Path):
    receipts = json.loads((days / "verified.json").read_bytes())["days"]
    if [r["day"] for r in receipts] != list(range(10)):
        raise ValueError("expected ten days")
    exports = []
    tables = []
    for day in receipts:
        root = days / f"day-{day['day']}" / "lake"
        pid = day["publication"]
        meta = read_snapshot(root, pid)
        exports.append(root / "publications" / pid)
        tables.append((str(root / "tables/silver"), meta["table_versions"]["silver"]))
    with duckdb.connect() as db:
        for name in ("minutes", "quotes"):
            db.read_parquet([str(p / (name + ".parquet")) for p in exports]).create_view(name)
        # Every trade and quote bucket is present in this dense synthetic fixture.
        expected = db.execute("""
            SELECT CASE WHEN instrument_id IN ('I9','I10') THEN instrument_id ELSE 'HOT' END,
                   minute_bucket, sum(trade_count + quote_count), sum(volume),
                   CAST(sum(notional) * 100 AS BIGINT)
            FROM minutes JOIN quotes USING (publication_id, venue, instrument_id, minute_bucket)
            GROUP BY 1, 2 ORDER BY 1, 2""").fetchall()
    if len(expected) != 43200 or sum(row[2] for row in expected) != 1_000_000:
        raise ValueError("unexpected Gold coverage")
    return tables, expected


def trial(events: DataFrame, layout: str, expected: list) -> dict:
    keys = ["book"] if layout == "book" else ["book", "minute"]
    query = (
        events.repartition(PARTS, *keys)
        .withColumn("part", f.spark_partition_id())
        .groupBy("book", "minute", "part")
        .agg(f.count("*"), f.sum("lots"), f.sum("cents"))
    )
    start = perf_counter()
    rows = query.collect()
    elapsed = perf_counter() - start
    counts = [0] * PARTS
    actual = []
    for book, minute, part, count, lots, cents in rows:
        counts[part] += count
        actual.append((book, minute, count, lots, cents))
    if sorted(actual) != expected:
        raise ValueError("Spark keys or values differ from audited Gold")
    return dict(layout=layout, seconds=round(elapsed, 6), partition_rows=counts)


def run(base: Path, days: Path, workers: int) -> None:
    tables, expected = inputs(days)
    trials = {}
    with managed_standalone(base, workers) as spark:
        sc = spark.sparkContext
        app = sc.applicationId
        spark.conf.set("spark.sql.adaptive.enabled", "false")
        spark.conf.set("spark.sql.shuffle.partitions", str(PARTS))
        frames = [
            spark.read.format("delta").option("versionAsOf", version).load(table)
            for table, version in tables
        ]
        events = (
            reduce(DataFrame.unionByName, frames)
            .selectExpr(
                "IF(instrument_id IN ('I9','I10'),instrument_id,'HOT') AS book",
                "event_ts_ns DIV 60000000000 AS minute",
                "COALESCE(trade_qty,0) AS lots",
                "COALESCE(CAST(trade_price * 100 AS BIGINT) * trade_qty,0) AS cents",
            )
            .cache()
        )
        if events.count() != 1_000_000:
            raise ValueError("incomplete Silver input")
        for pair in range(5):
            order = ("book", "minute") if pair % 2 == 0 else ("minute", "book")
            for layout in order:
                label = f"{pair}-{layout}"
                sc.setJobGroup(label, "aggregate one million events")
                trials[label] = trial(events, layout, expected)
        if max(trials["0-book"]["partition_rows"]) <= max(trials["0-minute"]["partition_rows"]):
            raise ValueError("partition imbalance did not decrease")
        events.unpersist()
    groups = metrics(base / "events", by_executor=True)
    for name, result in trials.items():
        if not groups[name]["tasks"] or len(groups[name]["executors"]) != workers:
            raise ValueError("incomplete task evidence")
        result.update(groups[name])
    result = dict(
        workers=workers,
        application=app,
        spark=spark.version,
        driver_python_peak_rss_bytes=peak(),
        gold_rows=len(expected),
        gold_sha256=digest(canonical(expected)),
        warmup_pairs=1,
        trials=trials,
    )
    (base / "verified.json").write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("days", type=Path)
    parser.add_argument("--workers", type=int, choices=(1, 2), required=True)
    args = parser.parse_args()
    signal.signal(signal.SIGALRM, interrupt)
    signal.alarm(600)
    run(args.directory.resolve(), args.days.resolve(), args.workers)
