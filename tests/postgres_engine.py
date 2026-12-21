"""Exercise real transactions and financial SQL on a fresh test-only database."""

import json
import os
import statistics
import sys
import unittest
from decimal import Decimal, localcontext
from pathlib import Path

import psycopg

from marketlake.postgres import initialize, publish_postgres
from marketlake.snapshots import read_snapshot

RESULT = {}


class Warehouse(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        socket = Path(os.environ.get("PGHOST", ""))
        if socket.parent != Path("/tmp") or not socket.name.startswith("ml-pg-"):
            raise RuntimeError("run via scripts/pg_check.py in a disposable database")
        cls.writer = psycopg.connect(autocommit=True)
        cls.addClassCleanup(cls.writer.close)
        cls.reader = psycopg.connect(autocommit=True)
        cls.addClassCleanup(cls.reader.close)
        RESULT["postgres_version"] = cls.writer.info.server_version
        initialize(cls.writer, "marketlake_history")
        initialize(cls.writer, "marketlake_scale")

    def test_history(self):
        root = DEMO / "lake"
        ids = json.loads((DEMO / "receipt.json").read_bytes())["steps"]
        a, b, c = [ids[i]["publication_id"] for i in (0, 2, 4)]
        prices = []
        expected = json.loads(Path("fixtures/expected.json").read_bytes())

        def submit(pid, fault=None):
            return publish_postgres(self.writer, "marketlake_history", root, pid, fault=fault)

        def observe(pid, position):
            row = self.reader.execute(
                "SELECT publication_id, volume, notional, vwap FROM marketlake_history.current_minutes"
            ).fetchall()
            item = expected[position]
            self.assertEqual(
                row, [(pid, item["volume"], Decimal(item["notional"]), Decimal(item["vwap"]))]
            )
            prices.append(str(row[0][-1]))

        with self.assertRaisesRegex(ValueError, "parent"):
            submit(c)
        self.assertEqual(submit(a)["status"], "published")
        observe(a, 0)
        with self.assertRaisesRegex(RuntimeError, "after_load"):
            submit(b, "after_load")
        observe(a, 0)
        self.assertEqual(
            self.reader.execute("SELECT count(*) FROM marketlake_history.minutes").fetchone(), (1,)
        )
        self.assertEqual(submit(b)["status"], "published")
        observe(b, 1)
        with self.assertRaisesRegex(RuntimeError, "after_commit"):
            submit(c, "after_commit")
        observe(c, 2)
        self.assertEqual(submit(c)["status"], "unchanged")
        observe(c, 2)
        with self.assertRaisesRegex(ValueError, "parent"):
            submit(b)
        self.assertEqual(
            self.reader.execute(
                "SELECT count(*), count(DISTINCT publication_id) FROM marketlake_history.minutes"
            ).fetchone(),
            (3, 3),
        )
        self.assertEqual(
            self.reader.execute(
                "SELECT count(*) FROM marketlake_history.financial_features "
                "WHERE simple_return IS NULL AND volatility_5m IS NULL AND mean_spread IS NULL"
            ).fetchone(),
            (3,),
        )
        self.assertEqual(
            self.reader.execute(
                "SELECT vwap FROM marketlake_history.minutes WHERE publication_id=%s", (a,)
            ).fetchone(),
            (Decimal("100.66666667"),),
        )
        RESULT["reader_vwap"] = prices
        RESULT["versions"] = 3

    def compare_index(self, pid: str, lo: int, hi: int) -> None:
        """Alternate plans on one disposable heap, leaving production constraints intact."""
        db = self.writer
        db.execute("CREATE TEMP TABLE probe AS TABLE marketlake_scale.minutes")
        db.execute("ANALYZE probe")
        self.assertEqual(db.execute("SELECT count(*) FROM probe").fetchone(), (28800,))
        query = """SELECT minute_bucket, vwap FROM probe
                   WHERE publication_id=%s AND venue='SIM' AND instrument_id='I1'
                   AND minute_bucket >= %s AND minute_bucket < %s ORDER BY minute_bucket"""
        args = (pid, lo, hi)
        expected = self.reader.execute(
            query.replace("FROM probe", "FROM marketlake_scale.minutes"), args
        ).fetchall()
        self.assertEqual(len(expected), 10)

        def nodes(node):
            yield node["Node Type"]
            for child in node.get("Plans", []):
                yield from nodes(child)

        trials = []
        plans = {}
        indexed = False
        with db.transaction(force_rollback=True):
            for pair in range(6):
                for use_index in (bool(pair % 2), not pair % 2):
                    if use_index != indexed:
                        db.execute(
                            "CREATE INDEX probe_range ON probe "
                            "(publication_id, venue, instrument_id, minute_bucket)"
                            if use_index
                            else "DROP INDEX pg_temp.probe_range"
                        )
                        indexed = use_index
                    # Warm and verify the actual ordered result before every measurement.
                    self.assertEqual(db.execute(query, args, prepare=False).fetchall(), expected)
                    plan = db.execute(
                        "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + query, args, prepare=False
                    ).fetchone()[0][0]
                    root = plan["Plan"]
                    self.assertEqual(root["Actual Rows"], len(expected))
                    operators = list(nodes(root))
                    if indexed:
                        self.assertTrue(any("Index" in op for op in operators), operators)
                    else:
                        self.assertIn("Seq Scan", operators)
                    name = "btree" if indexed else "heap"
                    plans.setdefault(name, plan)
                    trials.append(
                        dict(
                            path=name,
                            execution_ms=plan["Execution Time"],
                            planning_ms=plan["Planning Time"],
                            operators=operators,
                            local_hits=root["Local Hit Blocks"],
                            local_reads=root["Local Read Blocks"],
                        )
                    )
        RESULT["index_study"] = dict(
            postgres=db.info.server_version,
            publication=pid,
            interval=[lo, hi],
            rows=28800,
            matched=len(expected),
            trials=trials,
            first_plans=plans,
        )
        print("MARKETLAKE_INDEX " + json.dumps(RESULT["index_study"], separators=(",", ":")))

    def test_scale(self):
        root = SMOKE
        result = publish_postgres(self.writer, "marketlake_scale", root)
        pid = result["publication_id"]
        self.assertEqual(
            [result["tables"][t]["rows"] for t in ("minutes", "daily", "quotes")],
            [28800, 20, 28800],
        )
        self.assertEqual(
            publish_postgres(self.writer, "marketlake_scale", root)["status"], "unchanged"
        )
        RESULT["reconciled"] = result["tables"]
        meta = read_snapshot(root, pid)
        cutoff = meta["available_at_ns"]
        sql = """SELECT minute_bucket, "close", simple_return, volatility_5m, mean_spread
                 FROM marketlake_scale.financial_features
                 WHERE publication_id=%s AND venue='SIM' AND instrument_id='I1'
                   AND known_at_ns <= %s ORDER BY minute_bucket"""
        self.assertEqual(self.reader.execute(sql, (pid, cutoff - 1)).fetchall(), [])
        rows = self.reader.execute(sql, (pid, cutoff)).fetchall()
        self.assertEqual(len(rows), 2880)
        returns = []
        with localcontext() as ctx:
            ctx.prec = 45
            for i, (minute, close, change, vol, spread) in enumerate(rows):
                self.assertEqual(minute, rows[0][0] + i)
                self.assertEqual(spread, Decimal("0.01"))
                if i == 0:
                    self.assertIsNone(change)
                else:
                    value = close / rows[i - 1][1] - 1
                    self.assertAlmostEqual(change, value, delta=Decimal("1e-14"))
                    returns.append(value)
                if i < 5:
                    self.assertIsNone(vol)
                else:
                    self.assertAlmostEqual(
                        vol, statistics.stdev(returns[-5:]), delta=Decimal("1e-12")
                    )
        RESULT["checked_feature_rows"] = len(rows)
        with self.writer.transaction(force_rollback=True):
            self.writer.execute(
                "DELETE FROM marketlake_scale.minutes WHERE instrument_id='I1' "
                "AND minute_bucket=%s",
                (rows[5][0],),
            )
            altered = self.writer.execute(sql, (pid, cutoff)).fetchall()
            self.assertIsNone(altered[5][2])
            self.assertTrue(all(r[3] is None for r in altered[5:10]))
            self.assertIsNotNone(altered[10][3])
        self.writer.execute("ANALYZE marketlake_scale.minutes")
        plan = self.reader.execute(
            """EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON)
               SELECT minute_bucket, vwap FROM marketlake_scale.minutes
               WHERE publication_id=%s AND venue='SIM' AND instrument_id='I1'
               AND minute_bucket >= %s AND minute_bucket < %s ORDER BY minute_bucket""",
            (pid, rows[0][0], rows[10][0]),
        ).fetchone()[0][0]
        self.assertEqual(plan["Plan"]["Actual Rows"], 10)
        RESULT["range_plan"] = plan
        self.compare_index(pid, rows[0][0], rows[10][0])
        # Simulate external modification in this disposable database only.
        self.writer.execute("UPDATE marketlake_scale.daily SET volume=volume+1")
        with self.assertRaisesRegex(ValueError, "daily differs"):
            publish_postgres(self.writer, "marketlake_scale", root)

    def test_schema_guards(self):
        with self.assertRaisesRegex(ValueError, "dedicated"):
            initialize(self.writer, "public")
        with self.assertRaises(psycopg.errors.DuplicateSchema):
            initialize(self.writer, "marketlake_history")
        with self.writer.transaction(), self.assertRaisesRegex(ValueError, "idle"):
            initialize(self.writer, "marketlake_new")


if __name__ == "__main__":
    SMOKE, DEMO, output = map(Path, sys.argv[1:])
    tests = unittest.main(argv=[sys.argv[0]], exit=False, verbosity=2)
    if not tests.result.wasSuccessful():
        raise SystemExit(1)
    output.write_text(json.dumps(RESULT, indent=2) + "\n")
