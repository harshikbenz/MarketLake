"""Build deterministic daily deliveries for the isolated Airflow exercise only."""

import os
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from daily_task import SCHEMA, warehouse

from marketlake.contracts import MINUTE_NS
from marketlake.manifests import canonical, decode, validate_manifest, write_batch
from marketlake.postgres import initialize
from marketlake.scheduling import EPOCH, require_day
from marketlake.snapshots import atomic_json
from marketlake.synthetic import DAY_NS, generate


def daily_rows(day):
    """One trade and one quote inside every minute. Preserve the seeded prices."""
    start = (day - EPOCH).days * DAY_NS
    cfg = dict(seed=42, rows=2880, instruments=1, days=1, start_ns=start)
    for i, raw in enumerate(generate(cfg)):
        row = decode(raw)
        t = start + i * (MINUTE_NS // 2) + 1_000_000_000
        row.update(event_ts_ns=t, received_ts_ns=t + 1_000_000)
        yield canonical(row)


def deliver(root, day, *, stale=False):
    rows = list(daily_rows(day))
    if stale:
        # Trades continue, but the final ten quotes are missing.
        rows = rows[:-20] + rows[-20::2]
    inbox = root / "inbox" / day.isoformat()
    inbox.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=inbox) as tmp:
        path = write_batch(Path(tmp) / "batch", rows)
        batch = validate_manifest(path)
        dest = inbox / batch.batch_id
        if not dest.exists():
            path.parent.rename(dest)
        if validate_manifest(dest / "manifest.json").batch_id != batch.batch_id:
            raise ValueError("invalid stored batch")
    atomic_json(inbox / "ready.json", {"batch_id": batch.batch_id})


if __name__ == "__main__":
    root = Path(os.environ["ML_ROOT"])
    first = require_day(os.environ["ML_FIRST_DAY"])
    last = require_day(os.environ["ML_LAST_DAY"])
    if sys.argv[1] == "seed":
        with warehouse() as db:
            initialize(db, SCHEMA)
        deliver(root, first)
        deliver(root, last, stale=True)
    elif sys.argv[1] == "repair":
        deliver(root, last)
    else:
        raise ValueError("unknown exercise stage")
