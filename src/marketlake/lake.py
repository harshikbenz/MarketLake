"""Single-writer ingestion into project-local Delta tables."""

import time
from collections.abc import Callable, Iterator
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as f

from .contracts import FIELDS, Event, integer, price
from .intake import IDENTITY, KEY, OUTCOMES, Record, Revision, classify, decode_batch, delay_bucket
from .manifests import Batch, validate_manifest

BRONZE = """
    batch_id string, file_sha string, source_path string, row_num long, raw binary,
    ingested_at_ns long, fingerprint string, outcome string, reason string, delay string,
    schema_version int, source string, venue string, event_id string, revision long,
    instrument_id string, event_ts_ns long, received_ts_ns long, source_seq long,
    operation string, event_type string, trade_price decimal(18,8), trade_qty long,
    bid decimal(18,8), ask decimal(18,8), bid_qty long, ask_qty long
"""


def _physical(row: Record, batch_id: str, now: int) -> Event:
    values: Event = dict(row.event or {})
    if row.event:
        for name in ("trade_price", "bid", "ask"):
            if values[name] is not None:
                values[name] = price(values[name])
        lag = integer(values["received_ts_ns"], "receipt") - integer(values["event_ts_ns"], "event")
        values["delay"] = delay_bucket(lag)
    values.update(
        batch_id=batch_id,
        file_sha=row.file_sha,
        source_path=row.source_path,
        row_num=row.row_num,
        raw=row.raw,
        ingested_at_ns=now,
        fingerprint=row.fingerprint,
        outcome=row.outcome,
        reason=row.reason,
    )
    return values


def _prior(history: DataFrame, incoming: list[Record]) -> Iterator[tuple[Revision, str]]:
    keys = {row.key() for row in incoming if row.event}
    if not keys:
        return
    lookup = history.sparkSession.createDataFrame(
        list(keys), "source string, venue string, event_id string, revision long"
    )
    # Only affected revisions return to the bounded driver. Two extrema prove disagreement.
    touched = history.join(lookup, list(KEY), "left_semi")
    for row in (
        touched.groupBy(*KEY).agg(f.min("fingerprint"), f.max("fingerprint")).toLocalIterator()
    ):
        key = (row.source, row.venue, row.event_id, row.revision)
        yield key, row[4]
        if row[4] != row[5]:
            yield key, row[5]


def _bronze(spark: SparkSession, batch: Batch, path: str) -> DataFrame:
    exists = DeltaTable.isDeltaTable(spark, path)
    seen: set[str] = set()
    if exists:
        history = spark.read.format("delta").load(path)
        sizes = {item.sha256: item.rows for item in batch.files}
        matching = history.where(f.col("file_sha").isin(list(sizes)))
        for row in (
            matching.groupBy("file_sha")
            .agg(f.count("*"), f.countDistinct("row_num"), f.min("row_num"), f.max("row_num"))
            .collect()
        ):
            if row[1] != sizes[row[0]] or row[2] != row[1] or row[3] != 1 or row[4] != row[1]:
                raise ValueError("incomplete Bronze file")
            seen.add(row[0])
    records = list(decode_batch(batch, seen))
    if records or not exists:
        classify(records, _prior(history, records) if exists else ())
        now = time.time_ns()
        frame = spark.createDataFrame(
            [_physical(row, batch.batch_id, now) for row in records], BRONZE
        )
        # All unseen files are written in one atomic commit under the single-writer contract.
        frame.write.format("delta").mode("append").save(path)
    return spark.read.format("delta").load(path)


def _merge(frame: DataFrame, path: str, keys: tuple[str, ...], silver: bool = False) -> None:
    spark = frame.sparkSession
    if not DeltaTable.isDeltaTable(spark, path):
        frame.write.format("delta").save(path)
        return
    condition = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    merge = DeltaTable.forPath(spark, path).alias("t").merge(frame.alias("s"), condition)
    if silver:
        merge = merge.whenMatchedUpdate(
            condition="s.first_received_ts_ns < t.first_received_ts_ns OR s.first_ingested_at_ns < t.first_ingested_at_ns",
            set={
                "first_received_ts_ns": "least(s.first_received_ts_ns, t.first_received_ts_ns)",
                "first_ingested_at_ns": "least(s.first_ingested_at_ns, t.first_ingested_at_ns)",
            },
        )
    merge.whenNotMatchedInsertAll().execute()


def _silver(rows: DataFrame) -> DataFrame:
    valid = rows.where("outcome IN ('accepted', 'duplicate')")
    partition = Window.partitionBy(*KEY)
    order = partition.orderBy("received_ts_ns", "file_sha", "row_num")
    return (
        valid.withColumn("first_ingested_at_ns", f.min("ingested_at_ns").over(partition))
        .withColumn("rank_in_revision", f.row_number().over(order))
        .where("rank_in_revision = 1")
        .select(
            *sorted(FIELDS - {"received_ts_ns"}),
            "first_ingested_at_ns",
            f.col("received_ts_ns").alias("first_received_ts_ns"),
        )
    )


def unresolved(bronze: DataFrame) -> DataFrame:
    """A disputed revision matters until an undisputed higher revision arrives."""
    return (
        bronze.where("outcome <> 'invalid'")
        .groupBy(*IDENTITY)
        .agg(
            f.max("revision").alias("latest"),
            f.max(f.when(f.col("outcome") == "conflict", f.col("revision"))).alias("disputed"),
        )
        .where("latest = disputed")
    )


def current(spark: SparkSession, lake: Path) -> DataFrame:
    """Provisional latest events for inspection. No backfill or publication policy here."""
    bronze = spark.read.format("delta").load(str(lake / "bronze"))
    if unresolved(bronze).take(1):
        raise ValueError("unresolved winning revision")
    history = spark.read.format("delta").load(str(lake / "silver"))
    window = Window.partitionBy(*IDENTITY).orderBy(f.desc("revision"))
    return (
        history.withColumn("winner", f.row_number().over(window))
        .where("winner = 1 AND operation = 'UPSERT'")
        .drop("winner")
    )


def process_batch(
    spark: SparkSession,
    manifest: Path,
    lake: Path,
    limit_ppm: int = 1000,
    *,
    checkpoint: Callable[[str], None] | None = None,
) -> Event:
    """Process one verified batch. Retry the same manifest before starting a new one."""
    integer(limit_ppm, "invalid_limit_ppm", 0, 1_000_000)
    batch = validate_manifest(manifest)
    bronze = _bronze(spark, batch, str(lake / "bronze"))
    if checkpoint:
        checkpoint("BRONZE_DONE")
    rows = bronze.where(f.col("batch_id") == batch.batch_id)
    rejected = rows.where("outcome IN ('invalid', 'conflict')")
    _merge(rejected, str(lake / "quarantine"), ("file_sha", "row_num"))
    _merge(_silver(rows), str(lake / "silver"), KEY, silver=True)
    metrics = rows.agg(
        f.count("*").alias("physical"),
        *(f.count(f.when(f.col("outcome") == outcome, 1)).alias(outcome) for outcome in OUTCOMES),
        *(
            f.count(f.when(f.col("delay") == bucket, 1)).alias(bucket)
            for bucket in ("on_time", "skew", "late", "backfill")
        ),
        f.count(f.when(f.col("operation") == "RETRACT", 1)).alias("retractions"),
    ).first()
    if metrics is None or sum(metrics[k] for k in OUTCOMES) != metrics.physical:
        raise ValueError("unbalanced physical row counts")
    data = metrics.asDict()
    total = sum(item.rows for item in batch.files)
    # Repackaging rejected bytes under a new name must not evade the quality limit.
    reused = total - data["physical"]
    invalid_in_manifest = data["invalid"]
    if reused:
        hashes = [item.sha256 for item in batch.files]
        invalid_in_manifest = bronze.where(
            f.col("file_sha").isin(hashes) & (f.col("outcome") == "invalid")
        ).count()
    invalid_rate_block = (
        data["invalid"] * 1_000_000 > limit_ppm * data["physical"]
        or invalid_in_manifest * 1_000_000 > limit_ppm * total
    )
    data.update(
        batch_id=batch.batch_id,
        reused_rows=reused,
        invalid_in_manifest=invalid_in_manifest,
        invalid_limit_ppm=limit_ppm,
        invalid_rate_block=invalid_rate_block,
    )
    quality = spark.createDataFrame([data])
    _merge(quality, str(lake / "dq_batch"), ("batch_id", "invalid_limit_ppm"))
    data["unresolved_keys"] = unresolved(bronze).count()
    data["blocked"] = invalid_rate_block or bool(data["unresolved_keys"])
    if checkpoint:
        checkpoint("SILVER_DONE")
    return dict(data)
