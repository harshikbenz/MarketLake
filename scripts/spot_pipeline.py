"""Publish one verified pair-day at a time using an isolated Spark staging directory."""

from datetime import date
from decimal import localcontext
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as f

from marketlake.binance import EPOCH, LOT, candles, compare
from marketlake.gold import aggregate
from marketlake.manifests import canonical, digest
from marketlake.spot import VERSION, check_range, identity, inventory, partition, unpack
from marketlake.synthetic import DAY_NS

PRICE = pa.decimal128(18, 8)
BAR_SCHEMA = pa.schema(
    [
        ("symbol", pa.string()),
        ("day", pa.date32()),
        ("minute_bucket", pa.int64()),
        ("open", PRICE),
        ("high", PRICE),
        ("low", PRICE),
        ("close", PRICE),
        ("volume", pa.decimal128(28, 8)),
        ("notional", pa.decimal128(38, 16)),
        ("trade_count", pa.int64()),
        ("vwap", PRICE),
        ("publication", pa.string()),
    ]
)


def normalize(spark: SparkSession, path: Path, day: date, symbol: str) -> DataFrame:
    """Validate the seven wire fields before decimal coercion or loss of precision."""
    fields = f.split(f.col("value"), ",", -1)
    ident, price, quantity, quote, stamp, maker, best = [fields[i] for i in range(7)]
    number = r"^(0|[1-9][0-9]{0,9})([.][0-9]{1,8})?$"
    px = price.cast("decimal(18,8)")
    qty = quantity.cast("decimal(18,8)")
    ts = stamp.cast("long") * (1000 if day.year >= 2025 else 1_000_000)
    start = (day - EPOCH).days * DAY_NS
    valid = (
        (f.size(fields) == 7)
        & ident.rlike(r"^[0-9]+$")
        & stamp.rlike(r"^[0-9]+$")
        & price.rlike(number)
        & quantity.rlike(number)
        & quote.rlike(number)
        & maker.isin("True", "False")
        & best.isin("True", "False")
        & (px > 0)
        & (qty > 0)
        & (ts >= start)
        & (ts < start + DAY_NS)
    )
    # ANSI mode rejects overflows. Writing all fields materializes this check for every row.
    seq = f.when(valid, ident.cast("long")).otherwise(f.raise_error("invalid spot trade"))
    return spark.read.text(str(path)).select(
        f.lit(symbol).alias("instrument_id"),
        seq.alias("source_seq"),
        ts.alias("event_ts_ns"),
        px.alias("trade_price"),
        (qty * 100_000_000).cast("long").alias("trade_qty"),
        maker.cast("boolean").alias("buyer_is_maker"),
    )


def reconcile(
    frame: DataFrame, official: dict, symbol: str, day: date, pid: str
) -> tuple[list, dict]:
    stats = frame.agg(
        f.count("*"), f.countDistinct("source_seq"), f.min("source_seq"), f.max("source_seq")
    ).first()
    total, unique, first, last = stats
    if not total or unique != total:
        raise ValueError("empty or duplicate trade IDs")
    if total != sum(bar[5] for bar in official.values()):
        raise ValueError("trade count differs from official candles")
    events = frame.selectExpr(
        "*",
        "'BINANCE' AS venue",
        "'spot_archive' AS source",
        "'TRADE' AS event_type",
        "CAST(source_seq AS STRING) AS event_id",
        "CAST(NULL AS DECIMAL(18,8)) AS bid",
        "CAST(NULL AS DECIMAL(18,8)) AS ask",
    )
    rows = aggregate(events)["minutes"].orderBy("minute_bucket").collect()
    bars = {}
    output = []
    with localcontext() as context:
        context.prec = 64
        for r in rows:
            volume = r.volume * LOT
            bars[r.minute_bucket] = (r.open, r.high, r.low, r.close, volume, r.trade_count)
            output.append(
                dict(
                    symbol=symbol,
                    day=day,
                    minute_bucket=r.minute_bucket,
                    open=r.open,
                    high=r.high,
                    low=r.low,
                    close=r.close,
                    volume=volume,
                    notional=r.notional * LOT,
                    trade_count=r.trade_count,
                    vwap=r.vwap,
                    publication=pid,
                )
            )
    result = compare(bars, official, day)
    if len(bars) != len(rows) or result["issues"] or sum(r.trade_count for r in rows) != total:
        raise ValueError(f"minute reconciliation failed {result['counts']} {result['issues'][:1]}")
    return output, dict(trades=total, min_id=first, max_id=last, **result["counts"])


def publish(spark: SparkSession, root: Path, symbol: str, day: date, inputs: dict) -> dict:
    folder = partition(root, symbol, day)
    folder.parent.mkdir(parents=True, exist_ok=True)
    cache = root / "cache"
    official = candles(cache / f"{symbol}-1m-{day}.zip", day)
    pid = identity(symbol, day, inputs)
    with TemporaryDirectory(dir=folder.parent) as tmp:
        stage = Path(tmp) / "candidate"
        stage.mkdir()
        raw = Path(tmp) / "trades.csv"
        unpack(cache / f"{symbol}-trades-{day}.zip", raw)
        silver = str(stage / "silver")
        normalize(spark, raw, day, symbol).write.format("delta").save(silver)
        frame = spark.read.format("delta").option("versionAsOf", 0).load(silver)
        output, counts = reconcile(frame, official, symbol, day, pid)
        check_range(folder, counts["min_id"], counts["max_id"])
        parquet = stage / "minutes.parquet"
        pq.write_table(pa.Table.from_pylist(output, schema=BAR_SCHEMA), parquet, compression="zstd")
        with duckdb.connect() as db:
            db.read_parquet(str(parquet)).create_view("bars")
            if db.execute("SELECT * FROM bars ORDER BY minute_bucket").fetchall() != [
                tuple(row[k] for k in BAR_SCHEMA.names) for row in output
            ]:
                raise ValueError("Parquet read-back mismatch")
        meta = dict(
            publication=pid,
            contract=VERSION,
            symbol=symbol,
            day=str(day),
            sources=inputs,
            timestamp_unit="us" if day.year >= 2025 else "ms",
            lot=str(LOT),
            silver_version=0,
            files=inventory(stage),
            **counts,
            bars_sha256=digest(
                canonical([[str(row[k]) for k in BAR_SCHEMA.names] for row in output])
            ),
        )
        (stage / "manifest.json").write_bytes(canonical(meta))
        (stage / "manifest.sha256").write_text(digest(canonical(meta)))
        stage.rename(folder)
    return meta
