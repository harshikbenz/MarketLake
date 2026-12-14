"""Compare two equivalent minute layouts. Measure the same projection, bounds and result."""

import argparse
import json
import statistics
import time
from pathlib import Path

import duckdb

from marketlake.manifests import digest
from marketlake.snapshots import read_snapshot

SQL = """SELECT instrument_id, count(*) AS active, sum(volume) AS lots, sum(notional) AS amount
       FROM bars WHERE day_bucket = ? GROUP BY instrument_id ORDER BY instrument_id"""


def measure(root, output):
    meta = read_snapshot(root, "current")
    pid = meta["publication_id"]
    source = root / "publications" / pid / "minutes.parquet"
    output.mkdir(parents=True, exist_ok=False)
    paths = {
        "single": str(output / "flat" / "bars.parquet"),
        "by_day": str(output / "dates" / "*/*.parquet"),
    }
    (output / "flat").mkdir()
    with duckdb.connect(config={"threads": 1}) as db:
        db.read_parquet(str(source)).create_view("source")
        # Same engine, compression, projection and relative row order in both layouts.
        db.table("source").write_parquet(paths["single"], compression="snappy")
        db.table("source").write_parquet(
            str(output / "dates"), compression="snappy", partition_by=["day_bucket"]
        )
        day = db.execute("SELECT min(day_bucket) FROM source").fetchone()[0]
        for path in paths.values():
            db.read_parquet(path, hive_partitioning=True).project(
                ",".join(f'"{c}"' for c in db.table("source").columns)
            ).create_view("other", replace=True)
            if db.execute(
                "(FROM source EXCEPT ALL FROM other) UNION ALL (FROM other EXCEPT ALL FROM source) LIMIT 1"
            ).fetchone():
                raise ValueError("layout drift")
    report = {"publication": pid, "query": SQL, "day": day, "threads": 1, "layouts": {}}
    expected = None
    with duckdb.connect(config={"threads": 1}) as db:
        for label, path in paths.items():
            db.read_parquet(path, hive_partitioning=True).create_view(label)
            files = list(
                output.glob("flat/*.parquet" if label == "single" else "dates/*/*.parquet")
            )
            report["layouts"][label] = {
                "files": len(files),
                "bytes": sum(p.stat().st_size for p in files),
                "warm_ms": [],
            }
        for i in range(12):
            for key in list(paths) if i % 2 == 0 else list(reversed(paths)):
                query = SQL.replace("FROM bars", "FROM " + key)
                start = time.perf_counter_ns()
                result = db.execute(query, [day]).fetchall()
                elapsed = (time.perf_counter_ns() - start) / 1e6
                info = report["layouts"][key]
                if i:
                    info["warm_ms"].append(elapsed)
                else:
                    info["first_in_session_ms"] = elapsed
                    info["plan"] = json.loads(
                        db.execute("EXPLAIN (FORMAT JSON) " + query, [day]).fetchone()[1]
                    )
                if expected is None:
                    expected = result
                if result != expected or not result:
                    raise ValueError("query parity")
    for item in report["layouts"].values():
        item["median_ms"] = statistics.median(item["warm_ms"])
    report["result_sha256"] = digest(json.dumps(expected, default=str).encode())
    (output / "layout.json").write_text(json.dumps(report, indent=2) + "\n")
    print({k: v["median_ms"] for k, v in report["layouts"].items()})


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("experiment", type=Path)
    args = parser.parse_args()
    measure(args.experiment / "smoke", args.experiment / "layout")
