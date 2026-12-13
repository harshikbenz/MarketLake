"""Offline checks, independent of the Spark installation."""

import json
import unittest
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory

from marketlake.contracts import MINUTE_NS, validate
from marketlake.demo import FIXTURES
from marketlake.intake import classify, decode_batch, delay_bucket
from marketlake.manifests import canonical, digest, validate_manifest, write_batch
from marketlake.reference import totals
from marketlake.synthetic import generate

A, B, C, D = [json.loads(line) for line in (FIXTURES / "events.jsonl").read_bytes().splitlines()]


class Ingestion(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)

    def parse(self, lines, folder="batch"):
        batch = validate_manifest(write_batch(self.root / folder, lines))
        return list(decode_batch(batch, set()))

    def test_silver_decimals_are_not_wire_prices(self):
        typed = dict(A, trade_price=Decimal("100.00000000"))
        self.assertEqual(totals([typed]), totals([A]))
        with self.assertRaisesRegex(ValueError, "price representation"):
            validate(typed)

    def test_generation(self):
        config = dict(seed=42, rows=40, instruments=10, days=2, start_ns=1735689600000000000)
        lines = list(generate(config))
        self.assertEqual(lines, list(generate(config)))
        self.assertNotEqual(lines, list(generate(dict(config, seed=43))))
        records = self.parse(lines)
        classify(records, ())
        self.assertEqual({r.outcome for r in records}, {"accepted"})
        self.assertEqual(len({r.key() for r in records}), 40)
        self.assertEqual(
            len({(r.event["instrument_id"], r.event["event_type"]) for r in records}), 20
        )
        self.assertEqual(len({r.event["event_ts_ns"] // (1440 * MINUTE_NS) for r in records}), 2)

    def test_immutability_and_corruption(self):
        path = write_batch(self.root, [b"hello"])
        self.assertEqual(write_batch(self.root, [b"hello"]), path)
        with self.assertRaisesRegex(ValueError, "immutable"):
            write_batch(self.root, [b"changed"])
        verified = validate_manifest(path)
        (self.root / "events.jsonl").write_bytes(b"changed\n")
        self.assertEqual(next(verified.files[0].lines()), b"hello")
        with self.assertRaisesRegex(ValueError, "digest"):
            validate_manifest(path)

    def test_manifest_contract(self):
        path = write_batch(self.root, [b"{}"])
        spec = json.loads(path.read_text())
        batch = validate_manifest(path)
        (entry,) = spec["files"]
        path.write_text(json.dumps(spec, indent=3))
        self.assertEqual(validate_manifest(path).batch_id, batch.batch_id)
        for bad in (
            dict(spec, schema_version=2),
            dict(spec, files=[]),
            dict(spec, files=[entry, entry]),
            dict(spec, files=[dict(entry, rows=2)]),
            dict(spec, files=[dict(entry, path="../events.jsonl")]),
        ):
            path.write_text(json.dumps(bad))
            with self.assertRaises(ValueError):
                validate_manifest(path)

    def test_physical_lines(self):
        path = write_batch(self.root, [b"first", b"", b"last"])
        other = b"other"
        (self.root / "other.jsonl").write_bytes(other)
        spec = json.loads(path.read_text())
        spec["files"].append(dict(path="other.jsonl", rows=1, sha256=digest(other)))
        path.write_bytes(canonical(spec))
        batch = validate_manifest(path)
        self.assertEqual(
            [(r.row_num, r.raw) for r in decode_batch(batch, set())],
            [(1, b"first"), (2, b""), (3, b"last"), (1, b"other")],
        )
        self.assertEqual([r.raw for r in decode_batch(batch, {batch.files[0].sha256})], [other])
        self.assertEqual(self.parse([], "empty"), [])

    def test_equal_economics(self):
        records = self.parse(
            map(
                canonical,
                [A, B, C, D, dict(A, trade_price="100.0", received_ts_ns=A["received_ts_ns"] - 1)],
            )
        )
        classify(records, ())
        self.assertEqual([r.outcome for r in records], ["accepted"] * 4 + ["duplicate"])
        self.assertEqual(records[0].fingerprint, records[-1].fingerprint)

    def test_disagreement_and_prior(self):
        changed = dict(A, trade_price="99")
        rows = self.parse(map(canonical, [A, changed, A, C]))
        classify(rows, ())
        self.assertEqual([r.outcome for r in rows], ["conflict"] * 3 + ["accepted"])
        prior = [(rows[0].key(), rows[0].fingerprint)]
        subsequent = self.parse(map(canonical, [changed, C]), "later")
        classify(subsequent, prior)
        self.assertEqual(subsequent[0].reason, "REVISION_CONFLICT")
        self.assertEqual(subsequent[1].outcome, "accepted")

    def test_invalid_input(self):
        crossed = dict(
            A,
            event_type="QUOTE",
            trade_price=None,
            trade_qty=None,
            ask="99",
            bid="100",
            ask_qty=1,
            bid_qty=2,
        )
        lines = [b"{", b"\xff", b'{"id":1,"id":2}', canonical(crossed), b"[]", b""]
        rows = self.parse(lines)
        classify(rows, ())
        self.assertEqual([r.raw for r in rows], lines)
        self.assertEqual(
            [r.reason for r in rows],
            [
                "MALFORMED_JSON",
                "INVALID_UTF8",
                "CONTRACT:DUPLICATE_KEY",
                "CONTRACT:crossed quote",
                "CONTRACT:EXPECTED_OBJECT",
                "MALFORMED_JSON",
            ],
        )

    def test_delay_boundaries(self):
        five = MINUTE_NS * 5
        week = MINUTE_NS * 1440 * 7
        self.assertEqual(
            [delay_bucket(d) for d in (-1, 0, five, five + 1, week, week + 1)],
            ["skew", "on_time", "on_time", "late", "late", "backfill"],
        )
