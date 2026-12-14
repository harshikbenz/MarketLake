"""Execute the cloud job's transformation body locally without contacting either provider."""

import sys
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow.parquet as pq

from marketlake.bridge import COLUMNS, PROJECT, bundle, configuration, reconcile
from marketlake.demo import FIXTURES
from marketlake.engine import local_session
from marketlake.manifests import write_batch

sys.path.insert(0, str(PROJECT))


class BridgeEngine(unittest.TestCase):
    def test_export_bridge(self):
        from jobs.databricks.smoke import execute

        spark = local_session()
        self.addCleanup(spark.stop)
        spark.sparkContext.setLogLevel("ERROR")
        cfg = configuration(PROJECT / "configs/cloud.json")
        with TemporaryDirectory() as tmp:
            cfg["volume_prefix"] = tmp
            base = Path(tmp)
            lines = (FIXTURES / "events.jsonl").read_bytes().splitlines()
            write_batch(base / "input/initial", lines[:2])
            write_batch(base / "input/correction", lines[2:])
            result = execute(spark, PROJECT, cfg, "123", None, ["initial", "correction"])
            out = base / "runs/123" / result["publication_id"]
            manifest, rows = bundle(out, 100)
            self.assertEqual(manifest, result)
            self.assertEqual(rows["minutes"][0][-2], 102)
            self.assertEqual(len(rows["daily"]), 1)
            self.assertEqual(rows["quotes"], [])
            arrow = {
                k: [
                    tuple(r[c] for c in cols)
                    for r in pq.read_table(out / f"{k}.parquet").to_pylist()
                ]
                for k, cols in COLUMNS.items()
            }
            self.assertEqual(reconcile(rows, arrow, result["publication_id"])["minutes"]["rows"], 1)
            with self.assertRaisesRegex(ValueError, "row limit"):
                bundle(out, 1)
            (out / "daily.parquet").write_bytes(b"corrupted")
            with self.assertRaisesRegex(ValueError, "checksum"):
                bundle(out, 100)


if __name__ == "__main__":
    unittest.main(verbosity=2)
