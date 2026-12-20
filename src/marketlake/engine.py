"""Spark and Delta configuration on one host."""

import os
import re
from pathlib import Path

from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession


def local_session() -> SparkSession:
    return _session("local[2]", 2)


def standalone_session(master: str, workers: int) -> SparkSession:
    """One executor per one-core worker on the same trusted filesystem."""
    match = re.fullmatch(r"spark://127[.]0[.]0[.]1:([1-9][0-9]{0,4})", master)
    if not match or int(match[1]) > 65535 or workers not in (1, 2):
        raise ValueError("expected a loopback master and one or two workers")
    if not os.environ.get("MARKETLAKE_DELTA_JARS"):
        raise ValueError("standalone requires the pinned Delta jars")
    return _session(master, workers)


def _session(master: str, workers: int) -> SparkSession:
    builder = (
        SparkSession.builder.master(master)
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
    if master.startswith("spark://"):
        builder = (
            builder.config("spark.driver.host", "127.0.0.1")
            .config("spark.driver.bindAddress", "127.0.0.1")
            # Each executor starts in its own scratch directory. Share the absolute
            # checkout path so Python workers can unpickle marketlake.gold.ratio.
            .config("spark.executorEnv.PYTHONPATH", str(Path(__file__).resolve().parents[1]))
            .config("spark.executor.cores", "1")
            .config("spark.cores.max", str(workers))
            .config("spark.executor.memory", "768m")
            .config("spark.dynamicAllocation.enabled", "false")
            .config("spark.default.parallelism", "4")
            .config("spark.scheduler.minRegisteredResourcesRatio", "1")
        )
    if log := os.environ.get("MARKETLAKE_EVENT_LOG"):
        builder = (
            builder.config("spark.eventLog.enabled", "true")
            .config("spark.eventLog.dir", log)
            .config("spark.eventLog.compress", "false")
        )
    jars = os.environ.get("MARKETLAKE_DELTA_JARS")
    if jars:
        paths = os.pathsep.join(os.path.abspath(path) for path in jars.split(","))
        builder = builder.config("spark.driver.extraClassPath", paths)
        if master.startswith("spark://"):
            builder = builder.config("spark.executor.extraClassPath", paths)
    else:
        builder = configure_spark_with_delta_pip(builder)
    return builder.getOrCreate()
