"""A self-checking presentation using the four-event fixture and a fresh local root."""

import argparse
import json
import time
from pathlib import Path

import duckdb

from marketlake.bridge import compare_readers
from marketlake.contracts import MINUTE_NS
from marketlake.demo import FIXTURES
from marketlake.engine import local_session
from marketlake.manifests import canonical, digest, write_batch
from marketlake.pipeline import publish
from marketlake.research import query
from marketlake.snapshots import control, export_snapshot, health, read_snapshot, switch_snapshot


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def run(base):
    base.mkdir(parents=True, exist_ok=False)
    root = base / "lake"
    lines = (FIXTURES / "events.jsonl").read_bytes().splitlines()
    expected = json.loads((FIXTURES / "expected.json").read_bytes())
    minute = json.loads(lines[0])["event_ts_ns"] // MINUTE_NS
    start = time.monotonic()
    initial = write_batch(base / "initial", lines[:2])
    correction = write_batch(base / "correction", lines[2:3])
    withdrawal = write_batch(base / "withdrawal", lines[3:])
    steps = []
    spark = local_session()
    spark.sparkContext.setLogLevel("ERROR")

    def observe(label, index, publication="current"):
        manifest = read_snapshot(root, publication)
        pid = manifest["publication_id"]
        with duckdb.connect() as db:
            rows = query(
                db,
                root,
                pid,
                "minutes",
                venue="SIM",
                instrument="I1",
                start_minute=minute,
                end_minute=minute + 1,
            ).fetchall()
        require(len(rows) == 1 and rows[0][0] == pid, "expected exactly one approved minute")
        bar = rows[0]
        values = {"volume": bar[-3], "notional": str(bar[-2]), "vwap": str(bar[-1])}
        require(values == {k: expected[index][k] for k in values}, f"financial mismatch at {label}")
        steps.append(dict(step=label, publication_id=pid, **values))
        print(f"{label:22}  {pid[:10]}   {values['volume']:>3}    {values['vwap']}", flush=True)
        return pid

    try:
        print("Step                    Publication  Lots   VWAP", flush=True)
        first = publish(spark, root, initial)
        old = observe("initial", 0)
        require(publish(spark, root, initial) == first, "retry changed manifest")
        require(observe("same batch", 0) == old, "retry changed approval")
        middle = publish(spark, root, correction)
        corrected = observe("correct T1", 1)
        require(middle["parent_id"] == old, "incorrect correction parent")
        try:
            publish(spark, root, withdrawal, fail_at="DURING_EXPORT")
        except RuntimeError as exc:
            if str(exc) != "injected crash: DURING_EXPORT":
                raise
        else:
            raise RuntimeError("expected a controlled interruption")
        ledger = root / "ledger.jsonl"
        failed = json.loads(ledger.read_bytes().splitlines()[-1])
        require(
            failed["stage"] == "FAILED" and health(root)["interrupted_or_running"],
            "missing failure evidence",
        )
        require(
            failed["publication_id"] not in control(root)["approved"], "partial candidate approved"
        )
        require(observe("after failed export", 1) == corrected, "failed candidate visible")
        final = publish(spark, root, withdrawal)
        latest = observe("retry T2 withdrawal", 2)
        require(
            final["parent_id"] == corrected and failed["publication_id"] == latest,
            "retry lost candidate identity",
        )
        require(observe("pinned initial", 0, old) == old, "old approval changed")
        with duckdb.connect() as db:
            changes = query(db, root, latest, "changes", before=old).fetchall()
        require(len(changes) == 1 and changes[0][5:8] == ("changed", 30, 10), "wrong pinned diff")
        switch_snapshot(root, old, latest, "rehearse historical review")
        require(observe("rollback", 0) == old, "rollback failed")
        switch_snapshot(root, latest, old, "review complete")
        require(observe("restored", 2) == latest, "restore failed")
        export_snapshot(root, latest, base / "bundle")
        checks = compare_readers(base / "bundle")
        events = [json.loads(line) for line in ledger.read_bytes().splitlines()]
        approvals = [entry for entry in events if entry["stage"] == "PUBLISHED"]
        require(len(approvals) == len(control(root)["approved"]) == 3, "expected three approvals")
        require(approvals[-1]["run"] != failed["run"], "execution attempt ID reused")
        require(
            spark.read.format("delta").load(str(root / "tables" / "bronze")).count() == 4,
            "replay duplicated physical trades",
        )
        receipt = dict(
            mode="local",
            steps=steps,
            approvals=len(approvals),
            bronze_rows=4,
            failed_attempt=failed["run"],
            successful_retry=approvals[-1]["run"],
            manifest_sha256=digest(canonical(final)),
            verified_tables=checks,
            actions=control(root)["switches"],
            duration_s=round(time.monotonic() - start, 3),
        )
        (base / "receipt.json").write_text(json.dumps(receipt, indent=2) + "\n")
        print("Verified all steps. Evidence in", base / "receipt.json")
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    run(parser.parse_args().directory)
