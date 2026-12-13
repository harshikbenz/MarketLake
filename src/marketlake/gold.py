"""Exact Spark bars and point-in-time research views."""

from decimal import ROUND_HALF_EVEN, Decimal, localcontext

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as f

from .contracts import MINUTE_NS
from .intake import IDENTITY
from .synthetic import DAY_NS

GROUP = ("venue", "instrument_id", "day_bucket")
TABLES = ("minutes", "daily", "quotes")


def ratio(numerator: Decimal, denominator: int) -> Decimal:
    """Avoid Spark decimal division losing scale before final rounding."""
    with localcontext() as ctx:
        ctx.prec = 64
        return (numerator / denominator).quantize(Decimal("0.00000001"), rounding=ROUND_HALF_EVEN)


def as_known_at(bronze: DataFrame, receipt_ns: int, ingestion_ns: int | None = None) -> DataFrame:
    """Filter actual observations first. Independent minima may describe different deliveries."""
    visible = bronze.where(
        (f.col("outcome") != "invalid") & (f.col("received_ts_ns") <= receipt_ns)
    )
    if ingestion_ns is not None:
        visible = visible.where(f.col("ingested_at_ns") <= ingestion_ns)
    identity = Window.partitionBy(*IDENTITY)
    winners = visible.withColumn("highest", f.max("revision").over(identity)).where(
        "revision = highest"
    )
    disputed = winners.groupBy(*IDENTITY).agg(f.countDistinct("fingerprint").alias("variants"))
    if disputed.where("variants > 1").take(1):
        raise ValueError("conflicting revisions at cutoff")
    order = identity.orderBy("received_ts_ns", "ingested_at_ns", "file_sha", "row_num")
    return (
        winners.withColumn("position", f.row_number().over(order))
        .where("position = 1 AND operation = 'UPSERT'")
        .drop("position", "highest")
    )


def affected_days(bronze: DataFrame, batch_ids: list[str]) -> list[int]:
    """Expand across all revisions, including the old side of a move or retraction."""
    valid = bronze.where("outcome <> 'invalid'")
    changed = valid.where(f.col("batch_id").isin(batch_ids)).select(*IDENTITY)
    days = (
        valid.join(changed, list(IDENTITY), "left_semi")
        .selectExpr(f"event_ts_ns DIV {DAY_NS} AS day_bucket")
        .distinct()
    )
    return sorted(row.day_bucket for row in days.collect())


def aggregate(events: DataFrame, days: list[int] | None = None) -> dict[str, DataFrame]:
    """Build complete UTC day slices. Caller supplies resolved, non-retracted events."""
    base = events.selectExpr(
        "*",
        f"event_ts_ns DIV {DAY_NS} AS day_bucket",
        f"event_ts_ns DIV {MINUTE_NS} AS minute_bucket",
    )
    if days is not None:
        base = base.where(f.col("day_bucket").isin(days))
    trades = base.where("event_type = 'TRADE'")
    order = f.struct("event_ts_ns", "source_seq", "event_id", "source")
    weighted = f.udf(ratio, "decimal(18,8)")
    px = f.col("trade_price")
    qty = f.col("trade_qty")

    def bars(daily: bool) -> DataFrame:
        fields = list(GROUP) if daily else [*GROUP, "minute_bucket"]
        extra = [f.countDistinct("minute_bucket").alias("active_minutes")] if daily else []
        return (
            trades.groupBy(*fields)
            .agg(
                f.min_by(px, order).alias("open"),
                f.max(px).alias("high"),
                f.min(px).alias("low"),
                f.max_by(px, order).alias("close"),
                f.count("*").alias("trade_count"),
                f.sum(qty).alias("volume"),
                f.sum(px * qty.cast("decimal(19,0)")).alias("notional"),
                *extra,
            )
            .withColumn("vwap", weighted("notional", "volume"))
        )

    spread = f.col("ask") - f.col("bid")
    quotes = (
        base.where("event_type = 'QUOTE'")
        .groupBy(*GROUP, "minute_bucket")
        .agg(
            f.count("*").alias("quote_count"),
            f.min(spread).alias("min_spread"),
            f.max(spread).alias("max_spread"),
            f.sum(spread).alias("spread_sum"),
        )
        .withColumn("event_weighted_mean_spread", weighted("spread_sum", "quote_count"))
        .drop("spread_sum")
    )
    return {"minutes": bars(False), "daily": bars(True), "quotes": quotes}
