"""Lose one owned Spark worker during a live task, recover and replay."""

import json
import signal
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from cluster_check import interrupt

from marketlake.engine import managed_standalone
from marketlake.standalone import recovery_tasks

ROWS = 1_000_000
PARTITIONS = 8


def run(base: Path) -> None:
    triggers = []
    release = base / "release"

    def summarize(index, events):
        # One slot per worker. Both initial tasks must be live before the loss.
        if not release.exists():
            (base / f"ready-{index}").touch()
            deadline = time.monotonic() + 90
            while not release.exists():
                if time.monotonic() > deadline:
                    raise TimeoutError("worker drill was never released")
                time.sleep(0.05)
        count = lots = cents = 0
        for event in events:
            qty = 1 + event % 5
            count += 1
            lots += qty
            cents += qty * (100 + event % 11)
        yield index, count, lots, cents

    # Independently sum the repeating 55-trade cycle and its remainder.
    cycles, remainder = divmod(ROWS, 55)
    expected = [ROWS, 0, 0]
    for i in range(55):
        lots = (cycles + (i < remainder)) * (i % 5 + 1)
        expected[1] += lots
        expected[2] += (100 + i % 11) * lots

    with managed_standalone(base, 2, drill=triggers.append) as spark:
        sc = spark.sparkContext
        app = sc.applicationId

        def aggregate(group):
            sc.setJobGroup(group, "trade counts, lots and cents")
            return sorted(
                sc.range(ROWS, numSlices=PARTITIONS).mapPartitionsWithIndex(summarize).collect()
            )

        with ThreadPoolExecutor(max_workers=1) as pool:
            job = pool.submit(aggregate, "loss")
            deadline = time.monotonic() + 75
            try:
                while len(list(base.glob("ready-*"))) != 2:
                    if job.done():
                        job.result()
                        raise RuntimeError("job completed before loss")
                    if time.monotonic() > deadline:
                        raise TimeoutError("two workers never became active")
                    time.sleep(0.05)
                start = time.perf_counter()
                triggers[0]()
            finally:
                release.touch()
            recovered = job.result(timeout=90)
            seconds = time.perf_counter() - start
        totals = [sum(row[i] for row in recovered) for i in (1, 2, 3)]
        if totals != expected or recovered != aggregate("replay"):
            raise ValueError("partition replay or trade totals differ")

    result = dict(
        application=app,
        spark=spark.version,
        events=ROWS,
        lots=totals[1],
        notional_cents=totals[2],
        loss_to_collect_s=round(seconds, 6),
        **recovery_tasks(base / "events" / app, PARTITIONS),
    )
    payload = json.dumps(result, indent=2)
    (base / "verified.json").write_text(payload + "\n")
    print(payload)


if __name__ == "__main__":
    signal.signal(signal.SIGALRM, interrupt)
    signal.alarm(300)
    run(Path(sys.argv[1]).resolve())
