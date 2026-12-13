"""Prove default fixture replay against the physical Delta tables in a fresh directory."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory

from marketlake.engine import local_session
from marketlake.intake import KEY
from marketlake.lake import process_batch
from marketlake.manifests import decode, write_batch
from marketlake.synthetic import generate


def main() -> None:
    config = decode(Path("configs/local.json").read_bytes())
    spark = local_session()
    try:
        with TemporaryDirectory() as work:
            root = Path(work)
            manifest = write_batch(root / "source", generate(config))
            lake = root / "lake"
            receipts = [process_batch(spark, manifest, lake) for _ in range(3)]
            if receipts[0]["blocked"] or receipts[1:] != [receipts[0]] * 2:
                raise ValueError("unexpected batch decisions")
            counts = {}
            for name in ("bronze", "silver", "quarantine", "dq_batch"):
                reader = spark.read.format("delta")
                latest = reader.load(str(lake / name))
                counts[name] = latest.count()
                initial = reader.option("versionAsOf", 0).load(str(lake / name))
                if latest.exceptAll(initial).take(1) or initial.exceptAll(latest).take(1):
                    raise ValueError(f"replay changed {name}")
                if name in ("bronze", "silver"):
                    key = ("file_sha", "row_num") if name == "bronze" else KEY
                    if latest.select(*key).distinct().count() != config["rows"]:
                        raise ValueError(f"unexpected {name} key count")
            if counts != {
                "bronze": config["rows"],
                "silver": config["rows"],
                "quarantine": 0,
                "dq_batch": 1,
            }:
                raise ValueError(counts)
            print(
                json.dumps(
                    {"submissions": 3, "rows": counts, "receipt": receipts[0]}, sort_keys=True
                )
            )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
