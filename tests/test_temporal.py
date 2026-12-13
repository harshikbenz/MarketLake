"""Compatibility boundaries use synthetic wire fixtures, no Spark runtime."""

import unittest

from marketlake.contracts import migrate_v2, normalize_wire
from marketlake.demo import FIXTURES
from marketlake.intake import Record, parse_record
from marketlake.manifests import decode

ORIGINAL, MINOR, BREAKING = (FIXTURES / "schema_change.jsonl").read_bytes().splitlines()


class Evolution(unittest.TestCase):
    def test_compatible_and_breaking(self):
        rows = [
            Record("fixture", "schema_change.jsonl", i, raw)
            for i, raw in enumerate((ORIGINAL, MINOR, BREAKING), 1)
        ]
        for row in rows:
            parse_record(row)
        self.assertIsNotNone(rows[0].event)
        self.assertEqual(rows[0].fingerprint, rows[1].fingerprint)
        self.assertNotEqual(rows[0].raw, rows[1].raw)
        self.assertIsNone(rows[2].event)
        self.assertEqual(migrate_v2(decode(BREAKING)), rows[0].event)

    def test_incompatible(self):
        minor = decode(MINOR)
        for bad in [
            dict(minor, schema_minor=2),
            dict(minor, provider_note=17),
            dict(minor, event_ts_ns=1735725610),
            dict(minor, unknown=None),
        ]:
            with self.assertRaises(ValueError):
                normalize_wire(bad)
        with self.assertRaises(ValueError):
            migrate_v2(dict(decode(BREAKING), event_id="other"))
