"""Publish ten independent daily snapshots and reconcile each against the raw events."""

import json
import platform
import signal
import sys
from decimal import localcontext
from pathlib import Path
from time import perf_counter

from audit_gold import check
from cluster_check import interrupt
from measure import metrics, peak, usage

from marketlake.engine import managed_standalone
from marketlake.manifests import validate_manifest, write_batch
from marketlake.pipeline import publish
from marketlake.standalone import publication_tasks
from marketlake.synthetic import DAY_NS, generate


def run(base: Path) -> None:
    config = json.loads(Path("configs/local.json").read_bytes())
    config.update(days=1, rows=100_000)
    results = []
    with managed_standalone(base, 2) as spark:
        app = spark.sparkContext.applicationId
        version = spark.version
        start = perf_counter()
        for day in range(10):
            settings = dict(
                config, start_ns=config["start_ns"] + day * DAY_NS, seed=config["seed"] + day
            )
            folder = base / f"day-{day}"
            source = write_batch(folder / "input", generate(settings))
            root = folder / "lake"
            spark.sparkContext.setJobGroup("smoke", f"publish day {day}")
            before = perf_counter()
            meta = publish(spark, root, source)
            seconds = perf_counter() - before
            pid = meta["publication_id"]
            spark.sparkContext.setJobGroup("verify", f"replay and reconcile day {day}")
            if publish(spark, root, source) != meta:
                raise ValueError("replay changed publication")
            quality = spark.read.format("delta").load(str(root / "tables/dq_batch")).first()
            if quality.physical != 100_000 or quality.accepted != 100_000:
                raise ValueError("unexpected quality totals")
            with localcontext() as ctx:
                ctx.prec = 64
                audit = check(
                    validate_manifest(source).files[0].lines(), root / "publications" / pid
                )
            if (audit["trades"], audit["quotes"]) != (50_000, 50_000):
                raise ValueError("unexpected event mix")
            results.append(
                dict(
                    day=day,
                    publication=pid,
                    publish_s=round(seconds, 6),
                    **audit,
                    lake_bytes=usage(root)["bytes"],
                    driver_python_peak_rss_bytes=peak(),
                )
            )
            print(json.dumps(results[-1]), flush=True)
        elapsed = perf_counter() - start
    if len({row["publication"] for row in results}) != 10:
        raise ValueError("expected distinct daily publications")
    result = dict(
        platform=platform.system(),
        machine=platform.machine(),
        spark=version,
        application=app,
        config_day_zero=config,
        workers=2,
        replay_per_day=1,
        days=results,
        seconds_including_generation_replay_and_audit=round(elapsed, 6),
        tasks=metrics(base / "events")["smoke"],
        executors=publication_tasks(base / "events" / app, 2),
    )
    (base / "verified.json").write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    signal.signal(signal.SIGALRM, interrupt)
    signal.alarm(1800)
    run(Path(sys.argv[1]).resolve())
