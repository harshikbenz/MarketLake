"""Disposable integration check for the exact local engine path, never a cloud test."""
import json
from decimal import Decimal
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import pyarrow.parquet as pq
from delta import configure_spark_with_delta_pip
from jsonschema import Draft202012Validator
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as f

from marketlake.demo import FIXTURES


def main() -> None:
    validators = {}
    for path in sorted((FIXTURES.parent / "schemas").glob("*.json")):
        spec = json.loads(path.read_text())
        Draft202012Validator.check_schema(spec)
        validators[path.stem] = Draft202012Validator(spec)
    rows = [json.loads(line) for line in (FIXTURES / "events.jsonl").read_text().splitlines()]
    for row in rows:
        validators["event_v1"].validate(row)
    builder = (
        SparkSession.builder.master("local[2]").appName("marketlake-contract")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "true")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.databricks.delta.snapshotPartitions", "1")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    try:
        print("Spark", spark.version, "Delta", version("delta-spark"),
              "DuckDB", duckdb.__version__, "PyArrow", version("pyarrow"))
        with TemporaryDirectory() as tmp, duckdb.connect() as db:
            # Project only fields needed for this trade fixture. All revisions are unique.
            fields = ("source", "venue", "event_id", "revision", "received_ts_ns",
                      "operation", "trade_price", "trade_qty")
            values = [tuple(Decimal(r[k]) if k == "trade_price" and r[k] else r[k]
                            for k in fields) for r in rows]
            schema = ("source string, venue string, event_id string, revision long, "
                      "received_ts_ns long, operation string, trade_price decimal(18,8), trade_qty long")
            path = str(Path(tmp) / "history")
            spark.createDataFrame(values, schema).write.format("delta").save(path)
            history = spark.read.format("delta").option("versionAsOf", 0).load(path)
            assert history.count() == 4
            window = Window.partitionBy("source", "venue", "event_id").orderBy(f.desc("revision"))
            for case in json.loads((FIXTURES / "expected.json").read_text()):
                cutoff = case["cutoff_ns"]
                output = Path(tmp) / str(cutoff)
                visible = (history.where(f.col("received_ts_ns") <= cutoff)
                           .withColumn("rank", f.row_number().over(window))
                           .where("rank = 1 AND operation = 'UPSERT'"))
                visible.groupBy().agg(
                    f.sum("trade_qty").alias("volume"),
                    f.sum(f.col("trade_price") * f.col("trade_qty").cast("decimal(19,0)")).alias("notional"),
                ).write.parquet(str(output))
                file, = output.glob("*.parquet")
                assert pq.read_schema(file).field("notional").type.scale == 8
                actual = db.execute("SELECT volume, notional FROM read_parquet(?)", [str(file)]).fetchone()
                assert actual == (case["volume"], Decimal(case["notional"])), actual
                print(cutoff, actual)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
