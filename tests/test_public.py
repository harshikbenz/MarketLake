"""No network required. Build small archives, including deliberately invalid ones."""

import json
import unittest
from datetime import date
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZipFile

from marketlake.binance import archive, candles, compare, stamp, trade_lines
from marketlake.manifests import digest

DAY = date(2025, 1, 1)
START = 1735689600000000
NAME = "ETHBTC-trades-2025-01-01.zip"
LINE = "99,0.03567000,0.17490000,0.00623868,1735689604555106,False,True\n"


class PublicData(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def fixture(self, data, name=NAME):
        path = self.root / name
        with ZipFile(path, "w") as f:
            f.writestr(path.stem + ".csv", data)
        return path

    def test_pin_before_decode(self):
        path = self.fixture(LINE)
        sha = digest(path.read_bytes())
        side = self.root / (NAME + ".CHECKSUM")
        side.write_text(f"{sha}  {NAME}\n")
        self.assertEqual(archive(self.root, NAME, sha, False), path)
        path.write_bytes(b"broken")
        with self.assertRaisesRegex(ValueError, "checksum"):
            archive(self.root, NAME, sha, False)
        side.write_text("wrong")
        with self.assertRaisesRegex(ValueError, "publisher"):
            archive(self.root, NAME, sha, False)

    def test_scale_and_timestamp_units(self):
        row = json.loads(next(trade_lines(self.fixture(LINE), DAY)))
        self.assertEqual(row["trade_qty"], 17490000)
        self.assertEqual(row["event_ts_ns"], 1735689604555106000)
        self.assertEqual(stamp("1704067201382", date(2024, 1, 1)), 1704067201382000000)
        for value in (START // 1000, START - 1, START + 86400000000):
            with self.assertRaisesRegex(ValueError, "unit"):
                stamp(str(value), DAY)
        for bad in (LINE * 2, LINE.replace("0.17490000", "0.000000001")):
            with self.assertRaises(ValueError):
                list(trade_lines(self.fixture(bad), DAY))

    def test_candle_boundaries(self):
        raw = f"{START},100,101,99,100,2,{START + 59999999},200,2,0,0,0\n"
        self.assertEqual(candles(self.fixture(raw), DAY)[20089 * 1440][-1], 2)
        for invalid in (raw * 2, raw.replace(str(START + 59999999), str(START + 60000000))):
            with self.assertRaisesRegex(ValueError, "candle"):
                candles(self.fixture(invalid), DAY)

    def test_empty_minutes_and_mismatches_remain_distinct(self):
        k = 20089 * 1440
        idle = (Decimal(100),) * 4 + (Decimal(0), 0)
        bar = (*idle[:4], Decimal(10), 1)
        ref = {k + i: idle for i in range(1440)}
        ref.update({k: bar, k + 2: bar, k + 3: bar})
        del ref[k + 4]
        result = compare({k: bar, k + 3: (*bar[:4], Decimal(11), 1)}, ref, DAY)
        self.assertEqual(
            result["counts"],
            dict(matched=1, no_trade=1436, missing_candle=1, missing_bar=1, different=1),
        )
        self.assertEqual(len(result["issues"]), 3)
