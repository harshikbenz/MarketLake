"""Application-side commands used by the Airflow DAG. All stages are restartable."""

import argparse
import json
import os
import sys
import time
from pathlib import Path
from uuid import uuid4

import psycopg

from marketlake.engine import managed_standalone
from marketlake.manifests import validate_manifest
from marketlake.pipeline import publish
from marketlake.postgres import publish_postgres
from marketlake.scheduling import StaleDelivery, delivery, freshness, require_day
from marketlake.snapshots import atomic_json, health, read_snapshot

SCHEMA = "marketlake_daily"


def warehouse():
    return psycopg.connect(
        host="db",
        dbname="market",
        user="publisher",
        password=os.environ["ML_DB_PASSWORD"],
        connect_timeout=10,
        autocommit=True,
    )


def stage(base, name, day, token, attempt):
    lake = base / "lake"
    if name == "validate":
        path = delivery(base, day)
        batch = validate_manifest(path)
        return {"token": batch.batch_id, "lag_ns": freshness(batch, day)}
    if not token:
        raise ValueError("missing upstream token")
    if name == "publish":
        source = delivery(base, day, token)
        with managed_standalone(base / "spark" / uuid4().hex, 2) as spark:
            meta = publish(spark, lake, source)
        if meta.get("validation") != "PASSED" or token not in meta["batch_ids"]:
            raise ValueError("batch was held or superseded")
        return {"token": meta["publication_id"]}

    current = health(lake)
    if (
        current["publication_id"] != token
        or current["latest_approval"] != token
        or current["interrupted_or_running"]
        or current["unpublished_batches"]
        or current["queued_records"]
    ):
        raise ValueError("unhealthy lake or unexpected active publication")
    manifest = read_snapshot(lake, token)
    with warehouse() as db:
        if name == "serve":
            # The isolated exercise alone injects a lost reply on the first attempt.
            inject = os.environ.get("ML_DRILL") == day.isoformat() and attempt == 1
            result = publish_postgres(
                db, SCHEMA, lake, token, fault="after_commit" if inject else None
            )
            return {"token": token, "status": result["status"], "tables": result["tables"]}
        result = db.execute("""
            SELECT publication_id,
                   (SELECT count(*) FROM marketlake_daily.current_minutes),
                   (SELECT count(*) FROM marketlake_daily.current_daily),
                   (SELECT count(*) FROM marketlake_daily.current_quotes)
            FROM marketlake_daily.active WHERE singleton
        """).fetchone()
        counts = [manifest["exports"][t]["rows"] for t in ("minutes", "daily", "quotes")]
        if result != (token, *counts):
            raise ValueError("serving pointer or count mismatch")
        return {"token": token, "rows": counts, "publication_age_ns": current["publication_age_ns"]}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("name", choices=["validate", "publish", "serve", "verify"])
    parser.add_argument("day", type=require_day)
    parser.add_argument("attempt", type=int)
    parser.add_argument("token", nargs="?")
    args = parser.parse_args()
    base = Path(os.environ["ML_ROOT"])
    events = base / "events"
    events.mkdir(parents=True, exist_ok=True)
    receipt = {
        "task": args.name,
        "day": args.day.isoformat(),
        "attempt": args.attempt,
        "started_ns": time.time_ns(),
    }
    path = events / f"{receipt['started_ns']}-{uuid4().hex}.json"
    try:
        result = stage(base, args.name, args.day, args.token, args.attempt)
    except Exception as exc:
        reason = "STALE" if isinstance(exc, StaleDelivery) else type(exc).__name__
        receipt.update(state="failed", reason=reason, finished_ns=time.time_ns())
        if isinstance(exc, StaleDelivery):
            receipt["detail"] = str(exc)
        atomic_json(path, receipt)
        print("MARKETLAKE_ALERT", json.dumps(receipt), file=sys.stderr)
        raise
    receipt.update(state="success", result=result, finished_ns=time.time_ns())
    atomic_json(path, receipt)
    print(result["token"])


if __name__ == "__main__":
    main()
