"""Gold financial oracle and as-known-at checks on a real Spark session."""

import json
import unittest
from decimal import Decimal

from marketlake.demo import FIXTURES
from marketlake.dimensions import CATALOG, dimension, with_symbols
from marketlake.engine import local_session
from marketlake.gold import aggregate, as_known_at
from marketlake.intake import classify, decode_batch
from marketlake.lake import BRONZE, _physical
from marketlake.manifests import Batch, SourceFile, canonical, digest
from marketlake.synthetic import DAY_NS

A, B, C, D = [json.loads(line) for line in (FIXTURES / "events.jsonl").read_bytes().splitlines()]


class Gold(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.spark = local_session()
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.addClassCleanup(cls.spark.stop)

    def frame(self, events):
        raw = b"\n".join(map(canonical, events))
        batch = Batch("example", (SourceFile("trades.jsonl", digest(raw), raw, len(events)),))
        rows = list(decode_batch(batch, set()))
        classify(rows, ())
        return self.spark.createDataFrame(
            [_physical(r, "example", i + 1) for i, r in enumerate(rows)], BRONZE
        )

    def test_financial_oracle(self):
        quote = dict(
            A, event_type="QUOTE", trade_price=None, trade_qty=None, bid="100", bid_qty=3, ask_qty=2
        )
        tied = dict(B, event_ts_ns=A["event_ts_ns"])
        next_trade = dict(
            A, event_id="T3", trade_price="110", event_ts_ns=A["event_ts_ns"] + 120_000_000_000
        )
        midnight = (A["event_ts_ns"] // DAY_NS + 1) * DAY_NS
        events = [
            tied,
            A,
            next_trade,
            dict(A, event_id="T4", event_ts_ns=midnight),
            *(
                dict(quote, event_id=f"Q{i}", ask=p)
                for i, p in enumerate(["100", "100.02", "100.04"])
            ),
        ]
        gold = aggregate(self.frame(events))
        first, second, third = gold["minutes"].orderBy("minute_bucket").collect()
        self.assertEqual(second.minute_bucket - first.minute_bucket, 2)
        self.assertEqual(third.day_bucket, first.day_bucket + 1)
        self.assertEqual((first.open, first.high, first.low, first.close), (100, 101, 100, 101))
        self.assertEqual(
            (first.volume, first.trade_count, first.notional, first.vwap),
            (30, 2, 3020, Decimal("100.66666667")),
        )
        daily, tomorrow = gold["daily"].orderBy("day_bucket").collect()
        self.assertEqual(
            (
                daily.open,
                daily.close,
                daily.volume,
                daily.notional,
                daily.vwap,
                daily.active_minutes,
            ),
            (100, 110, 40, 4120, 103, 2),
        )
        self.assertEqual(tomorrow.volume, 10)
        (q,) = gold["quotes"].collect()
        self.assertEqual(
            (q.quote_count, q.min_spread, q.max_spread, q.event_weighted_mean_spread),
            (3, 0, Decimal("0.04"), Decimal("0.02")),
        )

    def test_dimension(self):
        data = CATALOG.read_bytes()
        with self.assertRaisesRegex(ValueError, "overlapping"):
            dimension(self.spark, data + data)
        history = dimension(self.spark, data)
        change = 1735776000000000000
        events = self.frame([dict(A, event_ts_ns=change - 1), dict(B, event_ts_ns=change)])
        self.assertEqual(
            [
                r.symbol
                for r in with_symbols(events, history, change).orderBy("event_ts_ns").collect()
            ],
            ["SIM1", "SIM1B"],
        )
        with self.assertRaisesRegex(ValueError, "instrument unavailable"):
            with_symbols(events, history, change - 1)

    def test_cutoffs(self):
        history = self.frame([A, B, C, D])
        cutoff = C["received_ts_ns"]
        self.assertEqual(
            as_known_at(history, cutoff, 2).where("event_id='T1'").first().trade_price, 100
        )
        self.assertEqual(
            as_known_at(history, cutoff).where("event_id='T1'").first().trade_price, 102
        )
        self.assertEqual(as_known_at(history, D["received_ts_ns"]).count(), 1)
        conflict = self.frame([A, dict(A, trade_price="500", received_ts_ns=cutoff)])
        self.assertEqual(as_known_at(conflict, cutoff - 1).first().trade_price, 100)
        with self.assertRaisesRegex(ValueError, "conflicting"):
            as_known_at(conflict, cutoff)


if __name__ == "__main__":
    unittest.main(verbosity=2)
