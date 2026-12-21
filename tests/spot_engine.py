"""Two-day public data checks use the committed receipt. Fixture checks need no network."""

import argparse
import json
from datetime import date
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from spot_pipeline import normalize, publish

from marketlake.engine import local_session
from marketlake.spot import partition, sources, study, verified


def fixture() -> None:
    day = date(2025, 1, 1)
    symbol = "DEMOUSDT"
    start = 1735689600000000
    spark = local_session()
    try:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            cache = root / "cache"
            cache.mkdir()
            archive = cache / f"{symbol}-trades-{day}.zip"
            ref = cache / f"{symbol}-1m-{day}.zip"
            lines = [f"10,12,2,24,{start},True,True", f"9,9,1,9,{start},False,True"]

            def write(path, data):
                with ZipFile(path, "w") as z:
                    z.writestr(path.stem + ".csv", "\n".join(data))

            candles = []
            for i in range(1440):
                ts = start + i * 60000000
                values = "9,12,9,12,3" if i == 0 else "12,12,12,12,0"
                candles.append(f"{ts},{values},{ts + 59999999},0,{2 if i == 0 else 0},0,0,0")
            write(ref, candles)
            write(archive, [lines[0]] * 2)
            folder = partition(root, symbol, day)
            try:
                publish(spark, root, symbol, day, {})
            except ValueError as e:
                assert "duplicate" in str(e)
            else:
                raise AssertionError("duplicate IDs accepted")
            assert not folder.exists()
            write(archive, lines)
            write(ref, [candles[0].replace("9,12,9,12", "9,13,9,12"), *candles[1:]])
            try:
                publish(spark, root, symbol, day, {})
            except ValueError as e:
                assert "reconciliation" in str(e)
            else:
                raise AssertionError("bad high accepted")
            assert not folder.exists()
            write(ref, candles)
            result = publish(spark, root, symbol, day, {})
            assert verified(root, symbol, day, {}) == result
            assert result["matched"] == 1 and result["no_trade"] == 1439
            import pyarrow.parquet as pq

            bar = pq.read_table(folder / "minutes.parquet").to_pylist()[0]
            assert (bar["open"], bar["close"], bar["vwap"]) == (9, 12, 11)
            path = root / "old.csv"
            path.write_text("1,9,1,9,1704067200000,True,True")
            row = normalize(spark, path, date(2024, 1, 1), symbol).first()
            assert row.event_ts_ns == 1704067200000000000
            try:
                normalize(spark, path, day, symbol).collect()
            except Exception as exc:
                assert "invalid spot trade" in str(exc)
            else:
                raise AssertionError("wrong timestamp unit accepted")
            print("Fixture verified including rejection, order, units and empty minutes")
    finally:
        spark.stop()


def database(root: Path) -> None:
    import psycopg
    from spot_store import load

    expected = json.loads(Path("docs/results/phase-11-real.json").read_bytes())["build"]
    runs = [json.loads(path.read_bytes()) for path in (root / "runs").glob("*/verified.json")]
    assert sorted(r["new"] for r in runs) == [0, 5]
    for r in runs:
        assert (r["trades"], r["matched"]) == (7552229, 7200)
        for a, b in zip(expected["partitions"], r["partitions"], strict=True):
            assert b["postgres"] == ("inserted" if r["new"] else "verified")
            for k in ("bars_sha256", "publication", "trades", "matched", "min_id", "max_id"):
                assert a[k] == b[k], k
    with psycopg.connect("") as db:
        if not (
            db.info.host.startswith("/tmp/spot.")
            and db.info.user == "marketlake"
            and db.execute("SHOW listen_addresses").fetchone() == ("",)
        ):
            raise ValueError("use only the isolated spot_check.sh database")
        rows = db.execute("""SELECT symbol,day,trades,active_minutes,open,close,
                                  round(vwap,8),daily_return
                           FROM marketlake_spot.daily ORDER BY day,symbol""").fetchall()
        assert len(rows) == 5
        for row, p in zip(rows, expected["partitions"], strict=True):
            assert row[:4] == (p["symbol"], date.fromisoformat(p["day"]), p["trades"], 1440)
            assert (row[-1] is None) == (row[1].day == 1)
        assert rows[0][4:7] == tuple(map(Decimal, ["93576", "94591.79", "94033.88864031"]))
        print("PostgreSQL daily results", rows)
        symbol, day = study()[0]
        folder = partition(root, symbol, day)
        meta = verified(root, symbol, day, sources(root, symbol, day, False))
        db.execute(
            "UPDATE marketlake_spot.minutes SET trade_count=trade_count+1 "
            "WHERE symbol=%s AND minute_bucket=28928160",
            (symbol,),
        )
        db.commit()
        try:
            load(folder, meta)
        except ValueError as exc:
            assert "PostgreSQL content" in str(exc)
        else:
            raise AssertionError("drift accepted")
        print("Disposable database drift rejected")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--disposable-study", type=Path)
    args = parser.parse_args()
    if args.disposable_study:
        database(args.disposable_study)
    else:
        fixture()
