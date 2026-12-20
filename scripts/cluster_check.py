"""Run a real publication against a fresh local Spark standalone master."""

import argparse
import json
import platform
import signal
import time
from pathlib import Path

import pyspark
from measure import smoke

from marketlake.engine import managed_standalone
from marketlake.manifests import write_batch
from marketlake.standalone import publication_tasks
from marketlake.synthetic import generate


def interrupt(signum, _frame):
    raise TimeoutError(f"cluster run interrupted by signal {signum}")


def run(base, workers):
    baseline = json.loads(Path("docs/results/phase-5-measurements.json").read_bytes())["benchmark"]
    config = json.loads(Path("configs/local.json").read_bytes())
    expected = baseline["smoke"]
    if config != baseline["config"]:
        raise ValueError("expected the pinned 100k workload")
    report = {}
    with managed_standalone(base, workers) as spark:
        source = write_batch(base / "input", generate(config))
        app_id = spark.sparkContext.applicationId
        smoke(spark, base, source, report, time.perf_counter())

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
        "executors": publication_tasks(base / "events" / app_id, workers),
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
    signal.signal(signal.SIGALRM, interrupt)
    signal.alarm(480)
    try:
        run(args.directory.resolve(), args.workers)
    finally:
        signal.alarm(0)
