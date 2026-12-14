"""Deterministic protocol tests. No account, driver or network access."""

import json
import unittest
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

from marketlake.bridge import COLUMNS, PROJECT, configuration, encoded, reconcile
from marketlake.manifests import digest
from marketlake.warehouse import load, stage_files

PID = "a" * 32
CONFIG = PROJECT / "configs" / "cloud.json"
MANIFEST = {"publication_id": PID, "parent_id": None}
ROW = (
    "SIM",
    "I1",
    20089,
    Decimal("100"),
    Decimal("100"),
    Decimal("100"),
    Decimal("100"),
    1,
    10,
    Decimal("1000"),
    1,
    Decimal("100"),
    PID,
)
EXPECTED = {"daily": [ROW], "minutes": [], "quotes": []}


class Session:
    """Only models conditional update, row storage and rollback. Does not parse Snowflake SQL."""

    def __init__(self):
        self.active = (None, None)
        self.stored = {name: [] for name in COLUMNS}
        self.inserts = 0
        self.sfqid = "offline"
        self.rowcount = 1
        self.rejected = False

    def cursor(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *args):
        pass

    def fetchall(self):
        return self.rows

    def execute(self, sql, args=()):
        q = " ".join(sql.upper().split())
        if q.startswith("SELECT PUBLICATION_ID, MANIFEST_HASH"):
            self.rows = [self.active]
        elif q.startswith('SELECT "VENUE"'):
            name = q.split(" FROM ")[1].split()[0].split(".")[1].lower()
            self.rows = EXPECTED[name] if "_STAGE." in q else self.stored[name]
        elif q == "BEGIN":
            self.before = self.stored.copy(), self.active
        elif q == "ROLLBACK":
            self.stored, self.active = self.before
        elif q.startswith("INSERT INTO") and "SELECT * FROM" in q:
            self.inserts += 1
            name = q.split(".")[-1].lower()
            self.stored[name] = EXPECTED[name]
        elif q.startswith("UPDATE"):
            self.rowcount = int(self.active[0] == args[2] and not self.rejected)
            if self.rowcount:
                self.active = args[:2]


class Protocol(unittest.TestCase):
    def test_exact_comparison(self):
        self.assertEqual(reconcile(EXPECTED, EXPECTED, PID)["daily"]["rows"], 1)
        with self.assertRaisesRegex(ValueError, "differs"):
            changed = (*ROW[:-2], Decimal("99.99"), PID)
            reconcile(EXPECTED, dict(EXPECTED, daily=[changed]), PID)
        with self.assertRaisesRegex(ValueError, "duplicate"):
            encoded("daily", [ROW, ROW], PID)
        with self.assertRaisesRegex(ValueError, "exact decimal"):
            encoded("daily", [(*ROW[:-2], 100.0, PID)], PID)

    def test_no_cloud_by_default(self):
        with self.assertRaises(ValueError):
            configuration(CONFIG, live=True)
        cfg = configuration(CONFIG)
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "unsafe.json"
            path.write_text(json.dumps(dict(cfg, namespace="SHARED")))
            with self.assertRaises(ValueError):
                configuration(path)

    def test_live_configuration_requires_real_scope_and_positive_budget(self):
        cfg = dict(
            configuration(CONFIG),
            workspace_host="https://workspace.invalid",
            snowflake_account="test",
            database="DB",
            warehouse="WH",
            currency="USD",
            max_spend=1,
        )
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "private-cloud.json"
            path.write_text(json.dumps(cfg))
            with self.assertRaisesRegex(ValueError, "example volume"):
                configuration(path, live=True)
            cfg["volume_prefix"] = "/Volumes/tests/research/ml/marketlake_dev"
            for spend in (0, -1, True, None):
                path.write_text(json.dumps(dict(cfg, max_spend=spend)))
                with self.assertRaisesRegex(ValueError, "spend"):
                    configuration(path, live=True)
            path.write_text(json.dumps(cfg))
            self.assertEqual(configuration(path, live=True), cfg)

    def test_upload_replay_and_load_guards(self):
        uploaded = [("file", "target", 1, 1, "NONE", "NONE", "UPLOADED")]
        skipped = [(*uploaded[0][:-1], "SKIPPED")]
        loaded = [("file", "LOADED", 1, 1, 1, 0)]
        exports = {name: {"sha256": digest(b"x"), "rows": 1} for name in COLUMNS}
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name in COLUMNS:
                (root / f"{name}.parquet").write_bytes(b"x")

            def stage(responses):
                cursor = Mock()
                cursor.fetchall.side_effect = responses
                stage_files(cursor, root, dict(MANIFEST, exports=exports), "MARKETLAKE_TEST")
                return [c.args[0] for c in cursor.execute.call_args_list]

            sql = stage([uploaded, loaded, skipped, loaded, skipped, loaded])
            self.assertEqual(sum("FORCE = TRUE" in q for q in sql), 3)
            with self.assertRaisesRegex(ValueError, "PUT"):
                stage([[(*uploaded[0][:-1], "ERROR")]])
            for bad in ([], [("file", "LOADED", 1, 0, 1, 0)], [("file", "LOADED", 1, 1, 1, 1)]):
                with self.assertRaisesRegex(ValueError, "COPY"):
                    stage([skipped, bad])
            (root / "minutes.parquet").write_bytes(b"changed")
            with self.assertRaisesRegex(ValueError, "file changed"):
                stage([])

    @patch("marketlake.warehouse.stage_files")
    @patch("marketlake.warehouse.bundle", return_value=(MANIFEST, EXPECTED))
    def test_lost_ack(self, files, stage):
        db = Session()
        cfg = configuration(CONFIG)
        with self.assertRaisesRegex(RuntimeError, "after load"):
            load(db, PROJECT, cfg, "after_load")
        self.assertEqual(db.active, (None, None))
        with self.assertRaisesRegex(RuntimeError, "acknowledgement"):
            load(db, PROJECT, cfg, "after_switch")
        self.assertEqual(db.active[0], PID)
        self.assertEqual(load(db, PROJECT, cfg)["publication_id"], PID)
        self.assertEqual(db.inserts, 3)
        self.assertEqual(stage.call_count, 2)

    @patch("marketlake.warehouse.stage_files")
    @patch("marketlake.warehouse.bundle", return_value=(MANIFEST, EXPECTED))
    def test_parent_guard(self, files, stage):
        db = Session()
        cfg = configuration(CONFIG)
        db.rejected = True
        with self.assertRaisesRegex(ValueError, "conditional"):
            load(db, PROJECT, cfg)
        self.assertFalse(any(db.stored.values()))
        db.active = ("b" * 32, None)
        with self.assertRaisesRegex(ValueError, "stale parent"):
            load(db, PROJECT, cfg)
