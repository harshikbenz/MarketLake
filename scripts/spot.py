"""Run the pinned real study, a historical range or a daily catch-up on local disk."""

import argparse
import fcntl
import json
import platform
import time
from contextlib import ExitStack
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from uuid import uuid4

from measure import metrics, peak
from spot_pipeline import publish

from marketlake.engine import managed_standalone
from marketlake.snapshots import atomic_json
from marketlake.spot import advance, due, partition, plan, sources, study, verified


def execute(args: argparse.Namespace, today: date) -> dict:
    root = args.root.resolve()
    root.mkdir(parents=True, exist_ok=True)
    with (root / ".writer").open("a") as lock, ExitStack() as stack:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        base = root / "runs" / uuid4().hex
        base.mkdir(parents=True)
        started = time.perf_counter()
        results = []
        spark = None
        try:
            if args.study:
                pairs = study()
            elif args.daily:
                pairs = due(root, args.symbols, today)
            else:
                pairs = plan(args.symbols, args.start, args.end, today)
            for symbol, day in pairs:
                label = f"{symbol}-{day}"
                print("Checking", label, flush=True)
                start = time.perf_counter()
                inputs = sources(root, symbol, day, args.fetch or args.daily)
                checked = time.perf_counter()
                folder = partition(root, symbol, day)
                new = not folder.exists()
                if new:
                    if spark is None:
                        spark = stack.enter_context(managed_standalone(base / "cluster", 2))
                        spark.conf.set("spark.sql.files.maxPartitionBytes", 16777216)
                        spark.conf.set("spark.sql.shuffle.partitions", 8)
                    spark.sparkContext.setJobGroup(label, label)
                    publish(spark, root, symbol, day, inputs)
                meta = verified(root, symbol, day, inputs)
                pg = None
                if args.postgres:
                    from spot_store import load

                    pg = load(folder, meta)
                if args.daily:
                    advance(root, symbol, day + timedelta(days=1))
                results.append(
                    dict(
                        **{k: v for k, v in meta.items() if k not in ("files", "sources")},
                        archive_bytes=sum(
                            (root / "cache" / name).stat().st_size for name in inputs
                        ),
                        new=new,
                        postgres=pg,
                        source_seconds=round(checked - start, 5),
                        seconds=round(time.perf_counter() - start, 5),
                    )
                )
                print(label, meta["trades"], "trades", meta["matched"], "matched", flush=True)
            stack.close()
            tasks = metrics(base / "cluster/events", by_executor=True) if spark else {}
            report = dict(
                system=platform.system(),
                machine=platform.machine(),
                python=platform.python_version(),
                utc_day=str(today),
                partitions=results,
                trades=sum(row["trades"] for row in results),
                matched=sum(row["matched"] for row in results),
                new=sum(row["new"] for row in results),
                seconds=round(time.perf_counter() - started, 5),
                python_peak_bytes=peak(),
                tasks=tasks,
            )
            atomic_json(base / "verified.json", report)
            atomic_json(root / "latest.json", report)
            return report
        except Exception as exc:
            atomic_json(base / "failed.json", dict(error=type(exc).__name__, completed=results))
            raise


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("work/spot"))
    parser.add_argument("--study", action="store_true")
    parser.add_argument("--daily", action="store_true")
    parser.add_argument("--symbols", nargs="+")
    parser.add_argument("--start", type=date.fromisoformat)
    parser.add_argument("--end", type=date.fromisoformat)
    parser.add_argument("--fetch", action="store_true")
    parser.add_argument("--postgres", action="store_true")
    args = parser.parse_args()
    if args.study:
        if args.symbols or args.daily or args.start or args.end:
            parser.error("--study uses fixed symbols and dates")
    elif not args.symbols or (
        (args.start or args.end) if args.daily else not (args.start and args.end)
    ):
        parser.error("use --symbols with either --daily or --start and --end")
    print("SPOT_RECEIPT", json.dumps(execute(args, datetime.now(UTC).date())))


if __name__ == "__main__":
    main()
