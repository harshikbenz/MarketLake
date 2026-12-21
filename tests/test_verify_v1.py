"""Counterexamples to successful commands with inconsistent release evidence."""

import unittest
from copy import deepcopy

from scripts.verify_v1 import RESULTS, engine, package_hash, read, schedule


class Release(unittest.TestCase):
    def setUp(self):
        self.cluster = read(RESULTS / "phase-6-two.json")
        self.demo = read(RESULTS / "phase-5-recovery.json")
        self.pg = read(RESULTS / "phase-7-postgres.json")
        self.loss = read(RESULTS / "phase-9-linux-loss.json")
        # The original SQL and cluster examples predate the joined check.
        self.pg["index_study"] = read(RESULTS / "phase-9-index.json")
        self.cluster["package_sha256"] = package_hash()

    def run_checks(self):
        return engine(self.cluster, self.demo, self.pg, self.loss)

    def test_reader_after_lost_acknowledgement(self):
        self.assertEqual(self.run_checks()["warehouse_rows"], 57620)
        self.pg["reader_vwap"][3] = "101.33333333"
        with self.assertRaisesRegex(ValueError, "reader history"):
            self.run_checks()

    def test_same_rows_wrong_values_or_version(self):
        for target, field, changed, reason in (
            (self.pg["index_study"], "publication", "other", "SQL publication"),
            (self.pg["reconciled"]["daily"], "sha256", "other", "warehouse values"),
            (self.cluster, "package_sha256", "old", "different source"),
            (self.pg, "temporary_database_removed", False, "database remains"),
            (self.loss, "replay_partitions", 7, "worker recovery"),
        ):
            with self.subTest(field=field):
                original = target[field]
                target[field] = changed
                with self.assertRaisesRegex(ValueError, reason):
                    self.run_checks()
                target[field] = original

    def test_schedule_allows_clock_variance_and_rejects_drift(self):
        record = read(RESULTS / "phase-8-airflow.json")
        expected = schedule(record)
        last = record["events"][-1]["result"]
        last["publication_age_ns"] += 1
        self.assertEqual(schedule(record), expected)
        for key, invalid in (("token", "wrong"), ("publication_age_ns", -1)):
            altered = deepcopy(record)
            altered["events"][-1]["result"][key] = invalid
            with self.assertRaises(ValueError):
                schedule(altered)
        with self.assertRaisesRegex(ValueError, "cleanup"):
            schedule(dict(record, cleaned=False))
        record["events"] = [e for e in record["events"] if e["state"] != "failed"]
        with self.assertRaisesRegex(ValueError, "task history"):
            schedule(record)
