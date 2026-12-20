"""Fast independent check of the shared financial view query, without PostgreSQL."""

import statistics
import unittest
from pathlib import Path

import duckdb


class FeatureSql(unittest.TestCase):
    def test_gaps_and_availability(self):
        view = (
            Path("sql/postgres/schema.sql")
            .read_text()
            .split("CREATE VIEW financial_features AS")[1]
        )
        with duckdb.connect() as db:
            db.execute(
                "CREATE TABLE publications AS SELECT 'A' publication_id, "
                "180000000001::BIGINT available_at_ns"
            )
            db.execute("""CREATE TABLE minutes AS SELECT 'A' publication_id, 'SIM' venue,
                        'I1' instrument_id, minute_bucket::BIGINT AS minute_bucket,
                        px AS "close", 100 AS notional FROM (VALUES
                        (0,100),(1,110),(2,99),(3,99),(4,99),(5,99),(7,120)
                        ) t(minute_bucket,px)""")
            db.execute("""CREATE TABLE quotes AS SELECT publication_id, venue, instrument_id,
                        minute_bucket, 0.02 AS event_weighted_mean_spread FROM minutes
                        WHERE minute_bucket=1""")
            rows = db.sql(view).order("minute_bucket").fetchall()
            self.assertEqual(len(rows), 7)
            self.assertEqual(rows[0][4], 180000000001)
            self.assertEqual(rows[-1][4], 480000000000)
            self.assertIsNone(rows[0][-1])
            self.assertAlmostEqual(float(rows[1][-1]), 0.02)
            self.assertAlmostEqual(rows[1][6], 0.1)
            self.assertAlmostEqual(rows[2][6], -0.1)
            self.assertTrue(all(row[7] is None for row in rows[:5]))
            self.assertAlmostEqual(rows[5][7], statistics.stdev([0.1, -0.1, 0, 0, 0]))
            self.assertEqual(rows[6][6:8], (None, None))


if __name__ == "__main__":
    unittest.main(verbosity=2)
