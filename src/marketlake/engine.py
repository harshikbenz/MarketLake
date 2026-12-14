"""Local Spark and Delta configuration shared by the probe and ingestion CLI."""

import os

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


def local_session() -> SparkSession:
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("marketlake")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.ansi.enabled", "true")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.databricks.delta.snapshotPartitions", "1")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
    )
    if log := os.environ.get("MARKETLAKE_EVENT_LOG"):
        builder = (
            builder.config("spark.eventLog.enabled", "true")
            .config("spark.eventLog.dir", log)
            .config("spark.eventLog.compress", "false")
        )
    jars = os.environ.get("MARKETLAKE_DELTA_JARS")
    if jars:
        # Local mode shares the driver's classpath. Avoid copying preinstalled jars via RPC.
        builder = builder.config("spark.driver.extraClassPath", os.pathsep.join(jars.split(",")))
    else:
        builder = configure_spark_with_delta_pip(builder)
    return builder.getOrCreate()
