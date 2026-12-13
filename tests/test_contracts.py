"""Independent examples for the v1 contract and reference calculation."""

import json
import unittest
from itertools import permutations

from marketlake.contracts import MAX_I64, MINUTE_NS, START_NS, STOP_NS, validate
from marketlake.demo import FIXTURES
from marketlake.reference import resolve, totals

ROWS = [json.loads(line) for line in (FIXTURES / "events.jsonl").read_text().splitlines()]
A, B, CORRECTION, RETRACTION = ROWS
END = RETRACTION["received_ts_ns"]
QUOTE = dict(A, event_type="QUOTE", trade_price=None, trade_qty=None,
             bid="100", ask="100", bid_qty=1, ask_qty=2)


class Contracts(unittest.TestCase):
    def test_invalid(self):
        for bad in [
            dict(A, schema_version=2), dict(A, revision=True), dict(A, revision=-1),
            dict(A, trade_price="0.0"), dict(A, trade_price=100.0), dict(A, trade_price="1e2"),
            dict(A, trade_price="0.000000001"), dict(A, trade_price="10000000000"),
            dict(A, trade_qty=0), dict(A, bid="90"), dict(A, extra=2), dict(A, source=""),
            dict(A, received_ts_ns=STOP_NS), dict(A, event_ts_ns=START_NS - 1),
            dict(A, event_ts_ns=1735725610000), dict(A, operation="RETRACT"),
            dict(QUOTE, bid="101"), dict(QUOTE, ask_qty=MAX_I64 + 1),
            {k: v for k, v in A.items() if k != "source_seq"},
        ]:
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                validate(bad)

    def test_valid_limits(self):
        validate(dict(A, source_seq=MAX_I64, event_ts_ns=START_NS, received_ts_ns=STOP_NS - 1,
                      trade_price="9999999999.99999999", trade_qty=MAX_I64))
        validate(QUOTE)
        self.assertIsNone(totals([QUOTE]))

    def test_all_orders_and_three_deliveries(self):
        for order in permutations(ROWS):
            for expected in json.loads((FIXTURES / "expected.json").read_text()):
                cutoff = expected.pop("cutoff_ns")
                self.assertEqual(totals(resolve(order * 3, cutoff)), expected)

    def test_cutoff_and_empty(self):
        self.assertEqual(resolve(ROWS, CORRECTION["received_ts_ns"] - 1), [A, B])
        self.assertEqual(resolve(ROWS, END), [CORRECTION])
        self.assertIsNone(totals(resolve([B, RETRACTION], END)))
        self.assertIsNone(totals(resolve([], END)))

    def test_conflict_requires_visible_higher_revision(self):
        conflict = dict(A, trade_price="200")
        for order in permutations([A, conflict, CORRECTION]):
            with self.assertRaisesRegex(ValueError, "conflicting"):
                resolve(order, B["received_ts_ns"])
            self.assertEqual(resolve(order, END), [CORRECTION])

    def test_duplicate_receipt_and_source_identity(self):
        later = dict(A, received_ts_ns=END, trade_price="100.00")
        self.assertEqual(resolve([later, A], END), [A])
        self.assertEqual(len(resolve([A, dict(A, source="other")], END)), 2)

    def test_group_boundary(self):
        boundary = A["event_ts_ns"] // MINUTE_NS * MINUTE_NS
        with self.assertRaisesRegex(ValueError, "one trade group"):
            totals([A, dict(B, event_ts_ns=boundary - 1)])

    def test_overflow(self):
        with self.assertRaises(OverflowError):
            totals([dict(A, trade_qty=MAX_I64), B])

    def test_half_even(self):
        for last, rounded in [("1", "1.00000000"), ("3", "1.00000002")]:
            pair = [dict(A, trade_price="1"), dict(B, trade_price="1.0000000" + last, trade_qty=10)]
            self.assertEqual(totals(pair)["vwap"], rounded)
