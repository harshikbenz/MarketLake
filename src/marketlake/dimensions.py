"""Frozen synthetic instrument history and effective-time lookup."""

from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as f

from .contracts import START_NS, STOP_NS, integer, price
from .manifests import decode

CATALOG = Path(__file__).resolve().parents[2] / "fixtures" / "instruments.jsonl"
SCHEMA = """instrument_id string, symbol string, currency string, tick_size decimal(18,8),
            lot_size decimal(18,8), effective_from_ns long, effective_to_ns long, known_at_ns long"""


def dimension(spark: SparkSession, data: bytes) -> DataFrame:
    rows = [decode(line) for line in data.splitlines()]
    ends: dict[str, int] = {}
    for row in sorted(rows, key=lambda x: integer(x["effective_from_ns"], "start")):
        key = str(row["instrument_id"])
        start = integer(row["effective_from_ns"], "start", START_NS, STOP_NS - 1)
        integer(row["known_at_ns"], "known", START_NS, STOP_NS - 1)
        end = row["effective_to_ns"]
        if start < ends.get(key, START_NS):
            raise ValueError("overlapping effective intervals")
        ends[key] = STOP_NS if end is None else integer(end, "end", start + 1, STOP_NS - 1)
        for name in ("tick_size", "lot_size"):
            row[name] = price(row[name])
    return spark.createDataFrame(rows, SCHEMA)


def catalog(spark: SparkSession, lake: Path, data: bytes) -> DataFrame:
    path = str(lake / "instrument_dim")
    if not DeltaTable.isDeltaTable(spark, path):
        dimension(spark, data).write.format("delta").save(path)
    return spark.read.format("delta").option("versionAsOf", 0).load(path)


def with_symbols(events: DataFrame, instruments: DataFrame, known_ns: int) -> DataFrame:
    """Reject missing mappings. The input dimension has disjoint half-open intervals."""
    e = events.alias("e")
    d = f.broadcast(instruments.where(f.col("known_at_ns") <= known_ns)).alias("d")
    match = (
        (e["instrument_id"] == d["instrument_id"])
        & (e["event_ts_ns"] >= d["effective_from_ns"])
        & (d["effective_to_ns"].isNull() | (e["event_ts_ns"] < d["effective_to_ns"]))
    )
    mapped = e.join(d, match, "left").select(
        "e.*", "d.symbol", "d.currency", "d.tick_size", "d.lot_size"
    )
    if mapped.where("symbol IS NULL").take(1):
        raise ValueError("instrument unavailable at cutoff")
    return mapped
