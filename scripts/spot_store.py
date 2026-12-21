"""Mirror each verified day transactionally. Use libpq environment variables."""

from datetime import date
from pathlib import Path

import psycopg
import pyarrow.parquet as pq

from marketlake.manifests import canonical, digest

DDL = Path(__file__).resolve().parents[1] / "sql/postgres/spot.sql"
COLUMNS = (
    "symbol,day,minute_bucket,open,high,low,close,volume,notional,trade_count,vwap,publication"
)


def load(folder: Path, meta: dict) -> str:
    key = meta["symbol"], date.fromisoformat(meta["day"])
    expected = meta["publication"], meta["bars_sha256"], meta["trades"], meta["matched"]
    table = pq.read_table(folder / "minutes.parquet", columns=COLUMNS.split(","))
    rows = list(zip(*(col.to_pylist() for col in table.columns), strict=True))
    if (
        len(rows) != meta["matched"]
        or sum(row[9] for row in rows) != meta["trades"]
        or digest(canonical([[str(v) for v in row] for row in rows])) != meta["bars_sha256"]
    ):
        raise ValueError("Parquet content differs from manifest")
    with psycopg.connect("") as db:
        db.execute(DDL.read_text())
        added = db.execute(
            """INSERT INTO marketlake_spot.partitions
               VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT (symbol,day) DO NOTHING""",
            (*key, *expected),
        ).rowcount
        stored = db.execute(
            """SELECT publication,bars_sha256,trades,active_minutes
               FROM marketlake_spot.partitions WHERE symbol=%s AND day=%s FOR UPDATE""",
            key,
        ).fetchone()
        if stored != expected:
            raise ValueError("conflicting PostgreSQL publication")
        if added:
            with db.cursor().copy(f"COPY marketlake_spot.minutes ({COLUMNS}) FROM STDIN") as copy:
                for row in rows:
                    copy.write_row(row)
        actual = db.execute(
            f"SELECT {COLUMNS} FROM marketlake_spot.minutes "
            "WHERE symbol=%s AND day=%s ORDER BY minute_bucket",
            key,
        ).fetchall()
        if actual != rows:
            raise ValueError("PostgreSQL content differs from Parquet")
    return "inserted" if added else "verified"
