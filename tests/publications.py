"""Exercise real Delta commits, interrupted local publication and immutable exports."""

import json
import unittest
from datetime import date
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
from jsonschema import validate

from marketlake.demo import FIXTURES
from marketlake.engine import local_session
from marketlake.gold import as_known_at
from marketlake.manifests import canonical, write_batch
from marketlake.pipeline import publish
from marketlake.snapshots import control, export_snapshot, health, read_snapshot, switch_snapshot
from marketlake.synthetic import DAY_NS

A, B, C, D = [json.loads(line) for line in (FIXTURES / "events.jsonl").read_bytes().splitlines()]


class Publications(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = local_session()
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.addClassCleanup(cls.spark.stop)

    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)

    def submit(self, tag, rows, fail=None):
        path = write_batch(self.root / tag, map(canonical, rows))
        return publish(self.spark, self.root, path, fail_at=fail)

    def bars(self, pid="current"):
        manifest = read_snapshot(self.root, pid)
        validate(
            manifest, json.loads((FIXTURES.parent / "schemas/publication_v1.json").read_text())
        )
        file = self.root / "publications" / manifest["publication_id"] / "minutes.parquet"
        with duckdb.connect() as db:
            return db.execute(
                "SELECT instrument_id, volume, vwap FROM read_parquet(?) ORDER BY minute_bucket",
                [str(file)],
            ).fetchall()

    def test_golden_and_recovery(self):
        with self.assertRaisesRegex(RuntimeError, "BRONZE_DONE"):
            self.submit("first", [A, B], "BRONZE_DONE")
        self.assertIsNone(control(self.root)["active"])
        first = self.submit("first", [A, B])
        for _ in range(2):
            self.assertEqual(first, self.submit("first", [A, B]))
        self.assertEqual(self.bars(), [("I1", 30, Decimal("100.66666667"))])
        with self.assertRaisesRegex(RuntimeError, "SILVER_DONE"):
            self.submit("price", [C], "SILVER_DONE")
        self.assertEqual(read_snapshot(self.root, "current"), first)
        middle = self.submit("price", [C])
        self.assertEqual(self.bars(), [("I1", 30, Decimal("101.33333333"))])
        with self.assertRaisesRegex(RuntimeError, "DURING_EXPORT"):
            self.submit("withdraw", [D], "DURING_EXPORT")
        self.assertEqual(self.bars(), [("I1", 30, Decimal("101.33333333"))])
        final = self.submit("withdraw", [D])
        events = [
            json.loads(line) for line in (self.root / "ledger.jsonl").read_bytes().splitlines()
        ]
        failed = [e for e in events if e["stage"] == "FAILED"][-1]
        self.assertEqual(failed["publication_id"], final["publication_id"])
        self.assertNotEqual(failed["run"], events[-1]["run"])
        self.assertEqual(self.bars(), [("I1", 10, 102)])
        self.assertEqual(self.bars(first["publication_id"]), [("I1", 30, Decimal("100.66666667"))])
        bronze = self.spark.read.format("delta").load(str(self.root / "tables/bronze"))
        self.assertEqual(bronze.count(), 4)
        earlier = as_known_at(bronze, B["received_ts_ns"]).orderBy("event_id").collect()
        self.assertEqual([r.trade_price for r in earlier], [100, 101])
        ledger = [json.loads(x) for x in (self.root / "ledger.jsonl").read_text().splitlines()]
        self.assertEqual([r["stage"] for r in ledger].count("FAILED"), 3)
        self.assertEqual([r["stage"] for r in ledger].count("PUBLISHED"), 3)
        old, latest = first["publication_id"], final["publication_id"]
        destination = self.root / "copy"
        self.assertEqual(export_snapshot(self.root, old, destination), first)
        with self.assertRaises(FileExistsError):
            export_snapshot(self.root, old, destination)
        with self.assertRaisesRegex(ValueError, "stale"):
            switch_snapshot(self.root, old, middle["publication_id"], "stale")
        switch_snapshot(self.root, old, latest, "review")
        self.assertEqual(self.bars(), [("I1", 30, Decimal("100.66666667"))])
        with self.assertRaisesRegex(ValueError, "restore"):
            self.submit("price", [C])
        switch_snapshot(self.root, latest, old, "resolved")
        self.assertEqual(health(self.root)["publication_id"], latest)
        self.assertEqual(
            [r["action"] for r in control(self.root)["switches"]], ["ROLLBACK", "RESTORE"]
        )
        file = self.root / "publications" / first["publication_id"] / "minutes.parquet"
        file.write_bytes(b"tamper")
        with self.assertRaisesRegex(ValueError, "corrupt export"):
            switch_snapshot(self.root, old, latest, "damaged")
        self.assertEqual(health(self.root)["publication_id"], latest)
        with self.assertRaisesRegex(ValueError, "corrupt export"):
            read_snapshot(self.root, first["publication_id"])

    def test_sorted_and_shuffled_replay(self):
        day = date(2025, 1, 1)
        base = self.root
        ids = set()
        for tag, records in [("sorted", [A, B, C, D]), ("shuffled", [D, C, B, A])]:
            with self.subTest(tag=tag):
                self.root = base / tag
                initial = self.submit("revisions", records)
                ids.add(initial["publication_id"])
                verified = publish(self.spark, self.root, rebuild=(day, day))
                self.assertEqual(self.bars(), [("I1", 10, 102)])
                self.assertEqual(verified, initial)
                self.assertEqual(verified, publish(self.spark, self.root, rebuild=(day, day)))
        self.assertEqual(len(ids), 1)

    def test_unapproved_orphan_and_repackaged_duplicate(self):
        with self.assertRaisesRegex(RuntimeError, "BEFORE_APPROVAL"):
            self.submit("one", [A], "BEFORE_APPROVAL")
        self.assertIsNone(control(self.root)["active"])
        (orphan,) = list((self.root / "publications").iterdir())
        with self.assertRaisesRegex(ValueError, "unknown publication"):
            read_snapshot(self.root, orphan.name)
        approved = self.submit("one", [A])
        self.assertEqual(approved["publication_id"], orphan.name)
        duplicate = dict(A, received_ts_ns=A["received_ts_ns"] + 1)
        self.assertEqual(self.submit("duplicate", [duplicate]), approved)
        self.assertEqual(len(control(self.root)["approved"]), 1)
        self.assertEqual(len(control(self.root)["processed"]), 2)
        self.assertFalse(control(self.root)["pending"])
        self.assertEqual(self.bars(), [("I1", 10, 100)])

    def test_conflict_must_allow_the_resolving_revision(self):
        held = self.submit("conflict", [A, dict(A, trade_price="101")])
        self.assertEqual(held["unresolved_keys"], 1)
        day = date(2025, 1, 1)
        with self.assertRaisesRegex(ValueError, "resolve conflicting revisions"):
            publish(self.spark, self.root, rebuild=(day, day))
        self.assertIsNone(control(self.root)["running"])
        self.assertIsNone(control(self.root)["active"])
        self.submit("resolution", [C])
        self.assertEqual(self.bars(), [("I1", 10, 102)])

    def test_move_queue_and_backfill(self):
        unaffected = dict(
            B,
            event_ts_ns=B["event_ts_ns"] + 3 * DAY_NS,
            received_ts_ns=B["received_ts_ns"] + 3 * DAY_NS,
        )
        first = self.submit("start", [unaffected, A])
        moved = dict(
            C,
            instrument_id="I2",
            event_ts_ns=C["event_ts_ns"] + DAY_NS,
            received_ts_ns=C["received_ts_ns"] + 10 * DAY_NS,
        )
        held = self.submit("move", [moved])
        self.assertEqual(held["status"], "HELD")
        self.assertEqual(health(self.root)["queued_records"], 1)
        self.assertEqual(read_snapshot(self.root, "current"), first)
        with self.assertRaisesRegex(ValueError, "expand"):
            publish(self.spark, self.root, rebuild=(date(2025, 1, 2), date(2025, 1, 2)))
        result = publish(self.spark, self.root, rebuild=(date(2025, 1, 1), date(2025, 1, 2)))
        self.assertEqual(result["parent_id"], first["publication_id"])
        self.assertEqual(self.bars(), [("I2", 10, 102), ("I1", 20, 101)])
        self.assertEqual(control(self.root)["queue"], {})
        removed = dict(
            moved,
            operation="RETRACT",
            revision=2,
            trade_qty=None,
            trade_price=None,
            received_ts_ns=moved["event_ts_ns"] + 100,
        )
        self.submit("remove", [removed])
        self.assertEqual(self.bars(), [("I1", 20, 101)])
        self.assertEqual(self.bars(first["publication_id"]), [("I1", 10, 100), ("I1", 20, 101)])


if __name__ == "__main__":
    unittest.main(verbosity=2)
