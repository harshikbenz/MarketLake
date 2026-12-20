"""Daily UTC delivery checks independent of the scheduler and of the wall clock."""

import re
from datetime import date
from pathlib import Path

from .contracts import MINUTE_NS, integer
from .intake import decode_batch
from .manifests import Batch, decode, validate_manifest
from .synthetic import DAY_NS

FRESHNESS_NS = 5 * MINUTE_NS
EPOCH = date(1970, 1, 1)


class StaleDelivery(ValueError):
    """The scheduled session is missing a required feed near its close."""


def require_day(label: str) -> date:
    day = date.fromisoformat(label)
    if day.isoformat() != label:
        raise ValueError("use YYYY-MM-DD")
    return day


def delivery(root: Path, day: date, version: str | None = None) -> Path:
    """Pin a ready marker once. Subsequent stages use the content ID from the DAG."""
    folder = root / "inbox" / day.isoformat()
    if version is None:
        value = decode((folder / "ready.json").read_bytes())["batch_id"]
        if not isinstance(value, str):
            raise ValueError("invalid ready marker")
        version = value
    if not re.fullmatch("[a-f0-9]{64}", version):
        raise ValueError("invalid batch ID")
    path = folder / version / "manifest.json"
    if validate_manifest(path).batch_id != version:
        raise ValueError("changed delivery")
    return path


def freshness(batch: Batch, day: date, limit_ns: int = FRESHNESS_NS) -> dict[str, int]:
    """Accept an inclusive lag bound and an exclusive session end for each feed."""
    integer(limit_ns, "freshness limit", 0, DAY_NS)
    start = (day - EPOCH).days * DAY_NS
    end = start + DAY_NS
    last: dict[str, int] = {}
    for row in decode_batch(batch, set()):
        event = row.event
        if not event or event["operation"] != "UPSERT":
            continue
        stamp = integer(event["event_ts_ns"], "event")
        if not start <= stamp < end:
            continue
        kind = str(event["event_type"])
        last[kind] = max(stamp, last.get(kind, 0))
    lags = {}
    for kind in ("TRADE", "QUOTE"):
        if kind not in last:
            raise StaleDelivery(f"{day} missing {kind}")
        lag = end - last[kind]
        if lag > limit_ns:
            raise StaleDelivery(f"{day} stale {kind}: lag_ns={lag} limit_ns={limit_ns}")
        lags[kind] = lag
    return lags
