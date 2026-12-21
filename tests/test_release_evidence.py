"""Recalculate the V1 release claims from archived measurements without a JVM."""

import unittest
from statistics import median

from scripts.verify_v1 import RESULTS, read


class Evidence(unittest.TestCase):
    def setUp(self):
        self.audit = read(RESULTS / "phase-10-local.json")
        self.report = read(RESULTS / "phase-10-measurements.json")
        self.linux = read(RESULTS / "phase-10-linux.json")

    def test_public_minute_coverage(self):
        days = read(RESULTS / "phase-4-public.json")["days"]
        self.assertEqual(set(days), {"2024-01-01", "2025-01-01"})
        matched = inactive = trades = 0
        for day in days.values():
            counts = day["counts"]
            self.assertEqual(counts["matched"] + counts["no_trade"], day["official_rows"])
            self.assertEqual(day["issues"], [])
            for key in ("missing_candle", "missing_bar", "different"):
                self.assertEqual(counts[key], 0)
            matched += counts["matched"]
            inactive += counts["no_trade"]
            trades += day["trades"]
        self.assertEqual((trades, matched, inactive), (64062, 2851, 29))
        self.assertEqual(trades, self.audit["public_trades"])

    def test_correction_comparison(self):
        paired = self.report["paired"]
        rows = paired["samples"]
        self.assertEqual(len(rows), 6)
        self.assertEqual(len({r["publication_id"] for r in rows}), 1)
        self.assertEqual([r["publication_id"] for r in rows], self.audit["trial_ids"])
        for method, days, published in (("full", 2, 14.78), ("incremental", 1, 11.45)):
            times = {r["trial"]: r["seconds"] for r in rows if r["trial"].startswith(method)}
            self.assertEqual(set(times), {f"{method}-{i}" for i in range(3)})
            self.assertTrue(all(len(r["days"]) == days for r in rows if r["trial"] in times))
            self.assertEqual(median(times.values()), paired["median_s"][method])
            self.assertEqual(round(median(times.values()), 2), published)

    def test_release_boundaries(self):
        audit = self.audit
        self.assertTrue(audit["offline"]["verified"])
        self.assertEqual({s["exit"] for s in audit["offline"]["steps"].values()}, {0})
        engine = self.linux["engine"]
        smoke = self.report["smoke"]
        self.assertEqual(smoke["manifest"]["code_hash"], audit["package_sha256"])
        self.assertEqual(smoke["manifest"]["publication_id"], engine["publication"])
        self.assertEqual(audit["offline"]["publication"], self.linux["smoke"]["publication"])
        self.assertEqual(engine["publication"], self.linux["smoke"]["publication"])
        self.assertEqual(smoke["independent_audit"], audit["smoke"])
        self.assertEqual(sum(audit["smoke"]["verified_rows"].values()), engine["warehouse_rows"])
        self.assertEqual(engine["warehouse_rows"], 57620)
        self.assertEqual(engine["feature_rows"], 2880)
        self.assertTrue(engine["database_removed"])
        self.assertTrue(self.linux["schedule"]["cleaned"])
        self.assertEqual(self.linux["schedule"]["final"][1:], [2, 2880, 2, 2880])
