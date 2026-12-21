"""Recompute the published summary offline. No timing threshold belongs in CI."""

import json
import unittest
from pathlib import Path
from statistics import median

from scripts.scale_report import summarize

RESULTS = Path("docs/results")


class ScaleEvidence(unittest.TestCase):
    def setUp(self):
        self.days = json.loads((RESULTS / "phase-9-days.json").read_bytes())
        self.runs = json.loads((RESULTS / "phase-9-queries.json").read_bytes())

    def test_report_reproduces_observations_and_excludes_warmups(self):
        expected = summarize(self.days, self.runs)
        self.assertEqual(expected["events"], 1_000_000)
        self.assertEqual(expected["book"]["max_rows"], 800_000)
        self.assertEqual(expected["minute"]["max_rows"], 126_994)
        self.assertAlmostEqual(expected["publish_s"], 324.612835)
        self.assertAlmostEqual(expected["minute"]["speedup"], 1.07402065, places=6)
        self.assertAlmostEqual(expected["book"]["speedup"], 1.08045813, places=6)
        for run in self.runs:
            for layout in ("book", "minute"):
                run["trials"]["0-" + layout]["seconds"] = 1_000
        self.assertEqual(summarize(self.days, self.runs), expected)

    def test_missing_observations_and_changed_results_fail(self):
        for field, bad in (("gold_sha256", "wrong"), ("workers", 2), ("warmup_pairs", 0)):
            with self.subTest(field=field), self.assertRaises(ValueError):
                summarize(self.days, [dict(self.runs[0], **{field: bad}), *self.runs[1:]])
        with self.assertRaises(ValueError):
            summarize(self.days, self.runs[:-1])
        self.runs[0]["trials"]["2-book"]["partition_rows"][0] += 1
        with self.assertRaises(ValueError):
            summarize(self.days, self.runs)

    def test_duplicate_publication_is_not_additional_volume(self):
        self.days["days"][-1] = self.days["days"][0]
        with self.assertRaises(ValueError):
            summarize(self.days, self.runs)

    def test_same_financial_output_across_hosts(self):
        mac = json.loads((RESULTS / "phase-9-mac.json").read_bytes())
        self.assertEqual({r["gold_sha256"] for r in self.runs}, {mac["gold_sha256"]})
        self.assertEqual(len(mac["publish_s_by_day"]), 10)
        self.assertAlmostEqual(sum(mac["publish_s_by_day"]), 221.912283)
        self.assertEqual(
            [day["verified_rows"] for day in self.days["days"]],
            [{"minutes": 14400, "daily": 10, "quotes": 14400}] * 10,
        )

    def test_worker_loss_on_both_hosts(self):
        for name in ("loss", "linux-loss"):
            result = json.loads((RESULTS / f"phase-9-{name}.json").read_bytes())
            self.assertNotEqual(result["removed_executor"], result["surviving_executor"])
            self.assertGreater(result["successful_attempt"], result["failed_attempt"])
            self.assertEqual(result["recovered_partitions"], 8)
            self.assertEqual(result["replay_partitions"], 8)
            self.assertEqual(
                (result["events"], result["lots"], result["notional_cents"]),
                (1_000_000, 3_000_000, 314_999_965),
            )

    def test_recovered_mac_trials(self):
        days = json.loads((RESULTS / "phase-9-mac-days.json").read_bytes())
        runs = json.loads((RESULTS / "phase-9-mac-queries.json").read_bytes())
        mac = json.loads((RESULTS / "phase-9-mac.json").read_bytes())
        report = summarize(days, runs)
        self.assertEqual(
            [r["publication"] for r in days["days"]],
            [r["publication"] for r in self.days["days"]],
        )
        self.assertEqual(days["tasks"], mac["tasks"])
        self.assertEqual(runs[0]["gold_sha256"], mac["gold_sha256"])
        for layout in ("book", "minute"):
            for actual, saved in zip(
                report[layout]["median_s_1_and_2"],
                mac["query_median_s_1_and_2"][layout],
                strict=True,
            ):
                self.assertAlmostEqual(actual, saved)

    def test_postgres_evidence(self):
        data = json.loads((RESULTS / "phase-9-index.json").read_bytes())
        self.assertEqual((data["rows"], data["matched"]), (28_800, 10))
        for path, op, ms in (("heap", "Seq Scan", 1.443), ("btree", "Index Scan", 0.0105)):
            samples = [t for t in data["trials"] if t["path"] == path]
            self.assertEqual(len(samples), 6)
            self.assertTrue(all(op in t["operators"] for t in samples))
            self.assertAlmostEqual(median(t["execution_ms"] for t in samples), ms)
