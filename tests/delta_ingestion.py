"""Real Spark/Delta checks, intentionally outside the dependency-free unit suite."""

import json
import unittest
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

from marketlake.demo import FIXTURES
from marketlake.engine import local_session
from marketlake.lake import current, process_batch
from marketlake.manifests import canonical, write_batch
from marketlake.reference import totals

A, B, C, D = [json.loads(line) for line in (FIXTURES / "events.jsonl").read_bytes().splitlines()]


class DeltaIngestion(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = local_session()
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.addClassCleanup(cls.spark.stop)

    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.lake = self.root / "lake"

    def table(self, name):
        return self.spark.read.format("delta").load(str(self.lake / name))

    def submit(self, folder, lines):
        return process_batch(self.spark, write_batch(self.root / folder, lines), self.lake)

    def test_physical_audit(self):
        quote = dict(
            A,
            event_id="Q",
            event_type="QUOTE",
            trade_price=None,
            trade_qty=None,
            ask="100",
            bid="100",
            ask_qty=1,
            bid_qty=2,
        )
        lines = [
            canonical(r)
            for r in (A, A, B, dict(B, trade_price="500"), quote, dict(quote, bid="101"))
        ] + [b"{", b"\xff"]
        result = self.submit("audit", lines)
        self.assertEqual(
            [
                result[k]
                for k in (
                    "physical",
                    "invalid",
                    "conflict",
                    "duplicate",
                    "accepted",
                    "unresolved_keys",
                )
            ],
            [8, 3, 2, 1, 2, 1],
        )
        self.assertTrue(result["invalid_rate_block"])
        bronze = self.table("bronze").orderBy("row_num").collect()
        self.assertEqual([bytes(r.raw) for r in bronze], lines)
        self.assertEqual([r.row_num for r in bronze], list(range(1, 9)))
        rejected = self.table("quarantine").orderBy("row_num").collect()
        self.assertEqual([r.row_num for r in rejected], [3, 4, 6, 7, 8])
        self.assertTrue(all(r.reason and r.batch_id == result["batch_id"] for r in rejected))
        self.assertEqual(self.table("silver").count(), 2)
        self.assertEqual(self.table("dq_batch").first().physical, 8)
        with self.assertRaisesRegex(ValueError, "unresolved"):
            current(self.spark, self.lake)

    def test_replay_and_revisions(self):
        lines = list(map(canonical, [A, B]))
        result = self.submit("first", lines)
        original = self.table("silver").orderBy("event_id").collect()
        self.assertEqual(totals([r.asDict() for r in original])["vwap"], "100.66666667")
        for _ in range(2):
            self.assertEqual(self.submit("first", lines), result)
            self.assertEqual(self.table("silver").orderBy("event_id").collect(), original)
        self.assertEqual(self.table("bronze").count(), 2)
        self.assertEqual(self.table("dq_batch").count(), 1)
        collision = self.submit("dispute", [canonical(dict(A, trade_price="999"))])
        self.assertTrue(collision["blocked"])
        self.assertEqual(collision["conflict"], 1)
        self.assertFalse(self.submit("correction", [canonical(C)])["blocked"])
        active = current(self.spark, self.lake).collect()
        self.assertEqual(totals([r.asDict() for r in active])["vwap"], "101.33333333")
        # A.0 remains disputed even after A.1 wins. B.0 is an uncontested repeat.
        disputed = dict(A, received_ts_ns=A["received_ts_ns"] - 1)
        early = dict(B, received_ts_ns=B["received_ts_ns"] - 1)
        receipt = self.submit("retract", list(map(canonical, [D, disputed, early])))
        self.assertEqual((receipt["duplicate"], receipt["retractions"]), (1, 1))
        self.assertEqual(receipt["conflict"], 1)
        self.assertFalse(receipt["blocked"])
        (last,) = current(self.spark, self.lake).collect()
        self.assertEqual(
            (last.event_id, last.trade_price, last.trade_qty), ("T1", Decimal("102"), 10)
        )
        revisions = self.table("silver").orderBy("event_id", "revision").collect()
        self.assertEqual(len(revisions), 4)
        self.assertEqual(revisions[0].first_received_ts_ns, A["received_ts_ns"])
        self.assertEqual(revisions[2].first_received_ts_ns, early["received_ts_ns"])
        self.assertEqual(revisions[2].first_ingested_at_ns, original[1].first_ingested_at_ns)
        self.assertEqual(revisions[0].first_ingested_at_ns, original[0].first_ingested_at_ns)

    def test_rename_and_move(self):
        first = write_batch(self.root / "initial", [canonical(A)])
        self.assertEqual(process_batch(self.spark, first, self.lake)["accepted"], 1)
        renamed = self.root / "initial" / "renamed.json"
        doc = json.loads(first.read_text())
        doc["files"][0]["path"] = "copy.jsonl"
        (first.parent / "copy.jsonl").write_bytes((first.parent / "events.jsonl").read_bytes())
        renamed.write_bytes(canonical(doc))
        receipt = process_batch(self.spark, renamed, self.lake)
        self.assertEqual((receipt["physical"], receipt["reused_rows"]), (0, 1))
        moved = dict(C, instrument_id="I2", event_ts_ns=C["event_ts_ns"] + 120_000_000_000)
        self.submit("move", [canonical(moved)])
        self.assertEqual(self.table("bronze").count(), 2)
        (winner,) = current(self.spark, self.lake).collect()
        self.assertEqual((winner.instrument_id, winner.event_ts_ns), ("I2", moved["event_ts_ns"]))

    def test_reused_bad_file_stays_blocked(self):
        path = write_batch(self.root / "bad", [b"{"])
        self.assertTrue(process_batch(self.spark, path, self.lake)["blocked"])
        doc = json.loads(path.read_text())
        doc["files"][0]["path"] = "alias.jsonl"
        (path.parent / "alias.jsonl").write_bytes(b"{\n")
        alias = path.parent / "alias.json"
        alias.write_bytes(canonical(doc))
        result = process_batch(self.spark, alias, self.lake)
        self.assertEqual(result["physical"], 0)
        self.assertEqual(result["invalid_in_manifest"], 1)
        self.assertTrue(result["blocked"])

    def test_empty(self):
        counts = self.submit("empty", [])
        self.assertEqual(counts["physical"], 0)
        self.assertFalse(counts["blocked"])
        self.assertEqual(self.table("silver").count(), 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
