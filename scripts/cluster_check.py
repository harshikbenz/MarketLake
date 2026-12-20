"""Run a real publication against a fresh local Spark standalone master."""

import argparse
import json
import os
import platform
import signal
import sys
import time
from pathlib import Path

import pyspark
from measure import smoke

from marketlake.engine import standalone_session
from marketlake.manifests import write_batch
from marketlake.standalone import cluster, publication_tasks
from marketlake.synthetic import generate


def interrupt(signum, _frame):
    raise TimeoutError(f"cluster run interrupted by signal {signum}")


def run(base, workers):
    home = Path(pyspark.__file__).parent.resolve()
    baseline = json.loads(Path("docs/results/phase-5-measurements.json").read_bytes())["benchmark"]
    config = json.loads(Path("configs/local.json").read_bytes())
    expected = baseline["smoke"]
    if config != baseline["config"]:
        raise ValueError("expected the pinned 100k workload")
    if not os.environ.get("MARKETLAKE_DELTA_JARS"):
        raise ValueError("set MARKETLAKE_DELTA_JARS before starting Spark")
    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
    os.environ["PYSPARK_PYTHON"] = sys.executable
    base.mkdir(parents=True, exist_ok=False)
    logs = base / "events"
    logs.mkdir()
    os.environ["MARKETLAKE_EVENT_LOG"] = logs.as_uri()
    source = write_batch(base / "input", generate(config))
    report = {}
    with cluster(home, base / "services", workers) as master:
        spark = standalone_session(master, workers)
        try:
            if spark.sparkContext.master != master:
                raise ValueError("wrong Spark master")
            spark.sparkContext.setLogLevel("ERROR")
            app_id = spark.sparkContext.applicationId
            smoke(spark, base, source, report, time.perf_counter())
        finally:
            spark.stop()

    actual = report["smoke"]
    for key in ("logical", "schemas", "independent_audit"):
        if actual[key] != expected[key]:
            raise ValueError(f"local baseline mismatch in {key}")
    manifest = actual["manifest"]
    if manifest["publication_id"] != expected["manifest"]["publication_id"]:
        raise ValueError("different publication on standalone executors")
    result = {
        "mode": "standalone",
        "hosts": 1,
        "workers": workers,
        "cores_per_worker": 1,
        "spark": pyspark.__version__,
        "platform": platform.system(),
        "application": app_id,
        "input_rows": actual["quality"]["physical"],
        "publication_id": manifest["publication_id"],
        "package_sha256": manifest["code_hash"],
        "submissions": actual["submissions"],
        "seconds_publish_only": round(actual["setup_to_approval_s"], 3),
        "executors": publication_tasks(logs / app_id, workers),
        "independent_audit": actual["independent_audit"],
        "logical": actual["logical"],
        "panel_rows": actual["panel"]["rows"],
    }
    payload = json.dumps(result, indent=2) + "\n"
    (base / "verified.json").write_text(payload)
    print(payload)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--workers", type=int, choices=[1, 2], default=2)
    args = parser.parse_args()
    signal.signal(signal.SIGTERM, interrupt)
    signal.signal(signal.SIGALRM, interrupt)
    signal.alarm(480)
    try:
        run(args.directory.resolve(), args.workers)
    finally:
        signal.alarm(0)
