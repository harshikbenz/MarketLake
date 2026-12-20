"""The normal unit suite has no Airflow, JVM, Docker or database dependency."""

import json
import unittest
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

from marketlake.contracts import MINUTE_NS
from marketlake.manifests import canonical, validate_manifest, write_batch
from marketlake.scheduling import StaleDelivery, delivery, freshness, require_day
from marketlake.synthetic import DAY_NS, generate

DAY = date(2025, 1, 1)
END = 1735776000000000000


def event(kind, lag, **changes):
    pair = list(generate(dict(seed=42, start_ns=END - DAY_NS, rows=2, instruments=1, days=1)))
    record = json.loads(pair[int(kind == "QUOTE")])
    record.update(event_ts_ns=END - lag, received_ts_ns=END - lag, **changes)
    return canonical(record)


class Schedule(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def store(self, *rows):
        label = self.root / "inbox" / DAY.isoformat()
        path = write_batch(self.root / "staging", rows)
        batch = validate_manifest(path)
        label.mkdir(parents=True, exist_ok=True)
        path.parent.rename(label / batch.batch_id)
        (label / "ready.json").write_text(json.dumps({"batch_id": batch.batch_id}))
        return batch

    def test_limit_inclusive_and_one_nanosecond_late(self):
        lag = 5 * MINUTE_NS
        a = self.store(event("TRADE", 1), event("QUOTE", lag))
        self.assertEqual(freshness(a, DAY), {"TRADE": 1, "QUOTE": lag})
        b = self.store(event("TRADE", 1), event("QUOTE", lag + 1))
        with self.assertRaisesRegex(StaleDelivery, "stale QUOTE"):
            freshness(b, DAY)

    def test_wrong_day_invalid_and_retracted_cannot_supply_feed(self):
        a = self.store(
            event("TRADE", 1),
            event("QUOTE", 0),
            event("QUOTE", DAY_NS + 1),
            event("QUOTE", 1, bid="999"),
            b"bad",
            event("QUOTE", 2, operation="RETRACT", bid=None, ask=None, bid_qty=None, ask_qty=None),
        )
        with self.assertRaisesRegex(StaleDelivery, "missing QUOTE"):
            freshness(a, DAY)

    def test_empty_and_stale_trade(self):
        with self.assertRaisesRegex(StaleDelivery, "missing TRADE"):
            freshness(self.store(), DAY)
        with self.assertRaisesRegex(StaleDelivery, "stale TRADE"):
            freshness(self.store(event("TRADE", DAY_NS), event("QUOTE", 1)), DAY)

    def test_new_marker_does_not_redirect_pinned_work(self):
        old = self.store(event("TRADE", 1))
        pinned = delivery(self.root, DAY)
        self.store(event("TRADE", 2))
        self.assertNotEqual(delivery(self.root, DAY), pinned)
        self.assertEqual(delivery(self.root, DAY, old.batch_id), pinned)
        (pinned.parent / "events.jsonl").write_bytes(b"modified")
        with self.assertRaisesRegex(ValueError, "digest"):
            delivery(self.root, DAY, old.batch_id)

    def test_malformed_or_absent_delivery(self):
        with self.assertRaises(FileNotFoundError):
            delivery(self.root, DAY)
        with self.assertRaises(ValueError):
            delivery(self.root, DAY, "../another")
        with self.assertRaises(ValueError):
            require_day("20250101")
        self.assertEqual(require_day("2025-01-01"), DAY)
