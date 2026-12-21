"""Offline archive, UTC scheduling, receipts and fail-closed replay."""

import json
import unittest
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from marketlake.manifests import canonical, digest
from marketlake.spot import (
    VERSION,
    advance,
    check_range,
    due,
    identity,
    inventory,
    partition,
    plan,
    sources,
    study,
    unpack,
    verified,
)
from scripts.spot_daily import next_run

DAY = date(2025, 1, 1)
SYMBOL = "XYZUSDT"


class Spot(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def test_closed_range(self):
        self.assertEqual(plan([SYMBOL], DAY, DAY, date(2025, 1, 2)), [(SYMBOL, DAY)])
        for symbols in ([], ["../hi"], ["btcUSDT"], [SYMBOL, SYMBOL]):
            with self.assertRaises(ValueError):
                plan(symbols, DAY, DAY, date(2025, 1, 2))
        with self.assertRaises(ValueError):
            plan([SYMBOL], DAY, DAY, DAY)
        with self.assertRaises(ValueError):
            plan([SYMBOL], date(2025, 1, 2), DAY, date(2025, 1, 3))

    def test_schedule_and_failed_day(self):
        now = datetime(2025, 1, 3, 2, tzinfo=UTC)
        self.assertEqual(next_run(now), now + timedelta(days=1))
        self.assertEqual(next_run(now - timedelta(seconds=1)), now)
        self.assertEqual(due(self.root, [SYMBOL], now.date()), [(SYMBOL, DAY)])
        later = date(2025, 1, 5)
        backlog = due(self.root, [SYMBOL], later)
        self.assertEqual([d.day for _, d in backlog], [1, 2, 3])
        advance(self.root, SYMBOL, date(2025, 1, 2))
        self.assertEqual(due(self.root, [SYMBOL], later), backlog[1:])
        advance(self.root, SYMBOL, date(2025, 1, 4))
        self.assertEqual(due(self.root, [SYMBOL], later), [])

    def test_archive(self):
        cache = self.root / "cache"
        cache.mkdir()
        for kind in ("1m", "trades"):
            path = cache / f"{SYMBOL}-{kind}-{DAY}.zip"
            with ZipFile(path, "w") as z:
                z.writestr(path.stem + ".csv", "trade")
            path.with_suffix(".zip.CHECKSUM").write_text(
                digest(path.read_bytes()) + "  " + path.name
            )
        self.assertEqual(len(sources(self.root, SYMBOL, DAY, False)), 2)
        unpack(path, self.root / "trade")
        self.assertEqual((self.root / "trade").read_text(), "trade")
        with ZipFile(path, "w") as z:
            z.writestr("../bad", "x")
        with self.assertRaisesRegex(ValueError, "checksum mismatch"):
            sources(self.root, SYMBOL, DAY, False)
        with self.assertRaisesRegex(ValueError, "archive contents"):
            unpack(path, self.root / "other")

    def test_publish_protection(self):
        folder = partition(self.root, SYMBOL, DAY)
        folder.mkdir(parents=True)
        path = folder / "minutes.parquet"
        path.write_bytes(b"original")
        meta = dict(
            publication=identity(SYMBOL, DAY, {}),
            contract=VERSION,
            symbol=SYMBOL,
            day=str(DAY),
            sources={},
            files=inventory(folder),
            min_id=3,
            max_id=6,
        )
        (folder / "manifest.json").write_bytes(canonical(meta))
        (folder / "manifest.sha256").write_text(digest(canonical(meta)))
        self.assertEqual(verified(self.root, SYMBOL, DAY, {}), meta)
        later = folder.parent / "2025-01-02"
        check_range(later, 7, 8)
        with self.assertRaisesRegex(ValueError, "overlapping"):
            check_range(later, 6, 9)
        with self.assertRaises(ValueError):
            verified(self.root, SYMBOL, DAY, {"a": "b"})
        path.write_bytes(b"changed")
        with self.assertRaises(ValueError):
            verified(self.root, SYMBOL, DAY, {})

    def test_study_receipt(self):
        receipt = json.loads(Path("docs/results/phase-11-real.json").read_bytes())
        first, again = receipt["build"], receipt["replay"]
        self.assertEqual((first["new"], again["new"], again["tasks"]), (5, 0, {}))
        self.assertTrue(all(len(v["executors"]) == 2 for v in first["tasks"].values()))
        self.assertEqual(len(first["tasks"]), 5)
        for trial in [first, again]:
            self.assertEqual((trial["trades"], trial["matched"]), (7552229, 7200))
            self.assertEqual(sum(p["trades"] for p in trial["partitions"]), 7552229)
            self.assertEqual(
                [(p["symbol"], date.fromisoformat(p["day"])) for p in trial["partitions"]], study()
            )
        for x, y in zip(first["partitions"], again["partitions"], strict=True):
            self.assertEqual(x["max_id"] - x["min_id"] + 1, x["trades"])
            self.assertEqual((x["matched"], x["no_trade"], x["different"]), (1440, 0, 0))
            for k in ("publication", "trades", "bars_sha256"):
                self.assertEqual(x[k], y[k])

    def test_linux_postgres_parity(self):
        mac = json.loads(Path("docs/results/phase-11-real.json").read_bytes())["build"]
        linux = json.loads(Path("docs/results/phase-11-linux.json").read_bytes())
        for phase, status in (("build", "inserted"), ("replay", "verified")):
            for a, b in zip(mac["partitions"], linux[phase]["partitions"], strict=True):
                self.assertEqual(b["postgres"], status)
                for key in ("publication", "trades", "matched", "bars_sha256"):
                    self.assertEqual(a[key], b[key])
