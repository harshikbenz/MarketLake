"""Spark and Delta configuration on one host."""

import os
import re
import signal
import sys
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from types import FrameType

import pyspark
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from .standalone import cluster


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


@contextmanager
def managed_standalone(
    directory: Path,
    workers: int,
    *,
    drill: Callable[[Callable[[], None]], None] | None = None,
) -> Iterator[SparkSession]:
    """Own the service lifetime and environment for one command-line application."""
    if not os.environ.get("MARKETLAKE_DELTA_JARS"):
        raise ValueError("set MARKETLAKE_DELTA_JARS before starting Spark")
    base = directory.resolve()
    base.mkdir(parents=True, exist_ok=False)
    logs = base / "events"
    logs.mkdir()
    settings = {
        "SPARK_LOCAL_IP": "127.0.0.1",
        "PYSPARK_PYTHON": sys.executable,
        "MARKETLAKE_EVENT_LOG": logs.as_uri(),
    }
    previous = {key: os.environ.get(key) for key in settings}

    def terminate(_signum: int, _frame: FrameType | None) -> None:
        raise InterruptedError("standalone application terminated")

    previous_term = signal.signal(signal.SIGTERM, terminate)
    os.environ.update(settings)
    try:
        home = Path(pyspark.__file__).parent.resolve()
        with cluster(home, base / "services", workers, drill=drill) as master:
            spark = standalone_session(master, workers)
            try:
                if spark.sparkContext.master != master:
                    raise ValueError("wrong Spark master")
                spark.sparkContext.setLogLevel("ERROR")
                yield spark
            finally:
                spark.stop()
    finally:
        signal.signal(signal.SIGTERM, previous_term)
        for key, value in previous.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value
