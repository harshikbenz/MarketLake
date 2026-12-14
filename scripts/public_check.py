"""Run the public fixture separately from synthetic research publications."""

import argparse
import json
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

from marketlake.binance import LOT, archive, candles, compare, trade_lines
from marketlake.engine import local_session
from marketlake.gold import aggregate
from marketlake.lake import current, process_batch
from marketlake.manifests import write_batch


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--fetch", action="store_true")
    p.add_argument("--cache", type=Path, default=Path("work/real"))
    p.add_argument("--report", type=Path, default=Path("work/public-check.json"))
    args = p.parse_args()
    pins = json.loads(Path("configs/binance.json").read_text())
    files = {n: archive(args.cache, n, h, args.fetch) for n, h in pins.items()}
    report = {"symbol": "ETHBTC", "lot_eth": str(LOT), "sha256": pins, "days": {}}
    spark = local_session()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        for day in (date(2024, 1, 1), date(2025, 1, 1)):
            with TemporaryDirectory() as tmp:
                root = Path(tmp)
                source = write_batch(
                    root / "input", trade_lines(files[f"ETHBTC-trades-{day}.zip"], day)
                )
                receipt = process_batch(spark, source, root / "tables")
                if (
                    receipt["blocked"]
                    or not receipt["physical"]
                    or receipt["physical"] != receipt["accepted"]
                ):
                    raise ValueError("archive rows rejected")
                frame = aggregate(current(spark, root / "tables"))["minutes"]
                rows = frame.collect()
                bars = {
                    r.minute_bucket: (r.open, r.high, r.low, r.close, r.volume * LOT, r.trade_count)
                    for r in rows
                }
                if (
                    len(rows) != len(bars)
                    or sum(r.trade_count for r in rows) != receipt["physical"]
                ):
                    raise ValueError("bar accounting")
                reference = candles(files[f"ETHBTC-1m-{day}.zip"], day)
                result = compare(bars, reference, day)
                result.update(
                    batch_id=receipt["batch_id"],
                    trades=receipt["physical"],
                    time_unit="ms" if day.year < 2025 else "us",
                    official_rows=len(reference),
                )
                report["days"][str(day)] = result
                print(day, result["counts"], flush=True)
    finally:
        spark.stop()
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, indent=2, default=str) + "\n")
    if any(d["issues"] for d in report["days"].values()):
        raise SystemExit("unreconciled minutes, inspect report")


if __name__ == "__main__":
    main()
