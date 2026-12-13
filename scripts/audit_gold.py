"""Independent raw-to-Parquet check for the pristine, revision-zero smoke publication."""

import json
import sys
from collections import defaultdict
from decimal import ROUND_HALF_EVEN, Decimal, localcontext
from pathlib import Path

import duckdb

from marketlake.manifests import validate_manifest
from marketlake.snapshots import read_snapshot


def average(total, count):
    return (total / count).quantize(Decimal("0.00000001"), rounding=ROUND_HALF_EVEN)


def check(raw, directory):
    trades, quotes, identities = [], [], set()
    for line in raw:
        row = json.loads(line)
        identity = row["source"], row["venue"], row["event_id"]
        if identity in identities or row["operation"] != "UPSERT" or row["revision"] != 0:
            raise ValueError("expected unique revision-zero smoke events")
        identities.add(identity)
        if row["event_type"] == "TRADE":
            trades.append(row)
        elif row["event_type"] == "QUOTE":
            quotes.append(row)
        else:
            raise ValueError("unknown event type")
    trades.sort(key=lambda r: (r["event_ts_ns"], r["source_seq"], r["event_id"], r["source"]))
    counts = {}
    with duckdb.connect() as db:
        for table in ("minutes", "daily", "quotes"):
            daily = table == "daily"
            bucket = "day_bucket" if daily else "minute_bucket"
            size = 86_400_000_000_000 if daily else 60_000_000_000
            groups = defaultdict(list)
            for row in quotes if table == "quotes" else trades:
                groups[row["venue"], row["instrument_id"], row["event_ts_ns"] // size].append(row)
            expected = []
            for key, events in sorted(groups.items()):
                count = len(events)
                if table == "quotes":
                    spreads = [Decimal(r["ask"]) - Decimal(r["bid"]) for r in events]
                    expected.append(
                        (*key, count, min(spreads), max(spreads), average(sum(spreads), count))
                    )
                else:
                    prices = [Decimal(r["trade_price"]) for r in events]
                    volume = sum(r["trade_qty"] for r in events)
                    amount = sum(p * r["trade_qty"] for p, r in zip(prices, events, strict=True))
                    extra = (
                        [len({r["event_ts_ns"] // 60_000_000_000 for r in events})] if daily else []
                    )
                    expected.append(
                        (
                            *key,
                            prices[0],
                            max(prices),
                            min(prices),
                            prices[-1],
                            count,
                            volume,
                            amount,
                            average(amount, volume),
                            *extra,
                        )
                    )
            fields = (
                '"open", high, low, "close", trade_count, volume, notional, vwap'
                if table != "quotes"
                else "quote_count, min_spread, max_spread, event_weighted_mean_spread"
            )
            if daily:
                fields += ", active_minutes"
            actual = db.execute(
                f"SELECT venue,instrument_id,{bucket},{fields} FROM read_parquet(?) ORDER BY 1,2,3",
                [str(directory / f"{table}.parquet")],
            ).fetchall()
            if actual != expected:
                raise ValueError(f"financial values or keys differ in {table}")
            counts[table] = len(actual)
    return {"trades": len(trades), "quotes": len(quotes), "verified_rows": counts}


def main():
    root = Path(sys.argv[1] if len(sys.argv) > 1 else "work/research")
    manifest = read_snapshot(root, "current")
    (bid,) = manifest["batch_ids"]
    source = validate_manifest(root / "sources" / bid / "manifest.json")
    if source.batch_id != bid:
        raise ValueError("wrong archive")
    with localcontext() as ctx:
        ctx.prec = 64
        report = check(
            (line for file in source.files for line in file.lines()),
            root / "publications" / manifest["publication_id"],
        )
    print(json.dumps({"manifest": manifest, "independent_check": report}, indent=2))


if __name__ == "__main__":
    main()
