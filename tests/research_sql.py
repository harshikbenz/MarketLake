"""Small hand-derived, pinned Parquet publications for the five research queries."""

import unittest
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb

from marketlake.manifests import canonical, digest
from marketlake.research import query
from marketlake.synthetic import DAY_NS

DAY = 20089
M = DAY * 1440
A, B = "a" * 32, "b" * 32
CLOSE = (DAY + 1) * DAY_NS


class Research(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.db = duckdb.connect()
        self.addCleanup(self.db.close)
        approved = {}
        for key in (A, B):
            directory = self.root / "publications" / key
            directory.mkdir(parents=True)
            # A contains minutes 0 and 1. B corrects 0 and moves 1 to minute 2.
            first = 100 if key == A else 102
            second = M + (1 if key == A else 2)
            sql = {
                "minutes": f"""SELECT 'SIM' venue,'I1' instrument_id,{DAY}::BIGINT day_bucket,
                    t AS minute_bucket,p AS "open",p high,p low,p AS "close",1 AS trade_count,
                    v AS volume,p*v AS notional,p AS vwap FROM
                    (VALUES ({M},{first},10),({second},101,20)) AS x(t,p,v)""",
                "quotes": f"""SELECT 'SIM' venue,'I1' instrument_id,{DAY}::BIGINT day_bucket,
                    t AS minute_bucket, 1 AS quote_count,0 AS min_spread,0.02 AS max_spread
                    FROM (VALUES ({M}),({M + 3})) AS x(t)""",
                "daily": f"""SELECT 'SIM' venue,i instrument_id,{DAY}::BIGINT day_bucket,
                    {first} AS "open",greatest(101,{first}) high,least(101,{first}) low,
                    101 AS "close",30 AS volume,{10 * first + 2020} AS notional,2 AS trade_count,
                    2 AS active_minutes,{("100.66666667" if key == A else "101.33333333")} AS vwap
                    FROM (VALUES ('I1'),('I2')) AS x(i)""",
            }
            exports = {}
            for name, body in sql.items():
                path = directory / (name + ".parquet")
                self.db.sql(f"SELECT *, '{key}' AS publication_id FROM ({body}) t").write_parquet(
                    str(path)
                )
                exports[name] = {"sha256": digest(path.read_bytes())}
            raw = canonical(
                dict(
                    publication_id=key,
                    validation="PASSED",
                    available_at_ns=CLOSE + (5 if key == B else -5),
                    exports=exports,
                )
            )
            approved[key] = digest(raw)
            (directory / "manifest.json").write_bytes(raw)
        (self.root / "control.json").write_bytes(canonical({"active": B, "approved": approved}))

    def test_minute_range(self):
        def window(start, end, venue="SIM"):
            return query(
                self.db,
                self.root,
                A,
                "minutes",
                venue=venue,
                instrument="I1",
                start_minute=start,
                end_minute=end,
            ).fetchall()

        self.assertEqual([r[3] for r in window(M, M + 1)], [M])
        self.assertEqual(window(M, M + 1, "SIM' OR TRUE --"), [])
        with self.assertRaises(ValueError):
            window(M, M)

    def test_ranking_coverage(self):
        args = dict(venue="SIM", day=DAY)
        self.assertEqual(
            [r[-2:] for r in query(self.db, self.root, A, "ranking", **args).fetchall()],
            [(3020, 1), (3020, 1)],
        )
        row = query(self.db, self.root, A, "coverage", **args).fetchone()
        self.assertEqual(row[4:], (2, 2, 1, 1, 1437, 0, Decimal("0.02")))

    def test_correction_diff(self):
        rows = query(self.db, self.root, "current", "changes", before=A).fetchall()
        self.assertEqual([r[5] for r in rows], ["changed", "removed", "added"])
        self.assertEqual(rows[0][-2:], (100, 102))
        self.assertEqual(query(self.db, self.root, A, "changes", before=A).fetchall(), [])
        with self.assertRaises(ValueError):
            query(self.db, self.root, "current", "changes", before="current")

    def test_panel_cutoffs_and_persistence(self):
        def panel(pub, ts):
            return query(self.db, self.root, pub, "panel", cutoff=ts)

        self.assertEqual(panel(A, CLOSE - 1).fetchall(), [])
        self.assertEqual(panel(B, CLOSE + 4).fetchall(), [])
        self.assertEqual(panel(A, CLOSE).fetchone()[-1], Decimal("100.66666667"))
        out = self.root / "out.parquet"
        panel("current", CLOSE + 5).write_parquet(str(out))
        row = self.db.read_parquet(str(out)).order("instrument_id").fetchone()
        self.assertEqual(
            row,
            (
                B,
                CLOSE + 5,
                CLOSE + 5,
                "unadjusted",
                "USD",
                "SIM",
                "I1",
                DAY,
                102,
                102,
                101,
                101,
                30,
                3040,
                2,
                2,
                Decimal("101.33333333"),
            ),
        )
        with self.assertRaisesRegex(ValueError, "unknown publication"):
            panel("unapproved", CLOSE)
        with self.assertRaisesRegex(ValueError, "missing arguments"):
            query(self.db, self.root, B, "panel")


if __name__ == "__main__":
    unittest.main(verbosity=2)
