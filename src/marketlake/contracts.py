"""Validate a single v1 envelope before making any financial calculations."""

import re
from decimal import Decimal

Event = dict[str, object]
MAX_I64 = 2**63 - 1
MINUTE_NS = 60_000_000_000
START_NS, STOP_NS = 946_684_800_000_000_000, 4_102_444_800_000_000_000
IDENTIFIERS = ("source", "venue", "event_id", "instrument_id")
TIMES = ("event_ts_ns", "received_ts_ns")
TRADE = ("trade_price", "trade_qty")
QUOTE = ("bid", "ask", "bid_qty", "ask_qty")
FIELDS = {
    *IDENTIFIERS,
    *TIMES,
    *TRADE,
    *QUOTE,
    "schema_version",
    "revision",
    "source_seq",
    "operation",
    "event_type",
}


def integer(value: object, field: str, low: int = 0, high: int = MAX_I64) -> int:
    # bool subclasses int in Python but is a different wire type.
    if type(value) is not int or not low <= value <= high:
        raise ValueError(f"invalid {field}")
    return value


def price(value: object) -> Decimal:
    if not isinstance(value, str) or not re.fullmatch(r"(0|[1-9][0-9]{0,9})(\.[0-9]{1,8})?", value):
        raise ValueError("invalid price representation")
    result = Decimal(value)
    if result <= 0:
        raise ValueError("nonpositive price")
    return result


def validate(row: Event) -> None:
    """Reject the first invalid field. No coercion or mutation."""
    if row.keys() != FIELDS:
        raise ValueError("missing or unknown fields")
    integer(row["schema_version"], "schema_version", 1, 1)
    for field in IDENTIFIERS:
        label = row[field]
        if not isinstance(label, str) or not re.fullmatch(r"[A-Za-z0-9_.:-]+", label):
            raise ValueError(f"invalid {field}")
    for field in TIMES:
        integer(row[field], field, START_NS, STOP_NS - 1)
    for field in ("source_seq", "revision"):
        integer(row[field], field)
    kind, op = row["event_type"], row["operation"]
    if kind not in ("TRADE", "QUOTE") or op not in ("UPSERT", "RETRACT"):
        raise ValueError("invalid event type or operation")
    active: tuple[str, ...] = TRADE if kind == "TRADE" else QUOTE
    if op == "RETRACT":
        active = ()
    for field in (*TRADE, *QUOTE):
        value = row[field]
        if field not in active:
            if value is not None:
                raise ValueError(f"expected null {field}")
        elif field.endswith("_qty"):
            integer(value, field, 1)
        else:
            price(value)
    if active == QUOTE and price(row["bid"]) > price(row["ask"]):
        raise ValueError("crossed quote")


def normalize_wire(row: Event) -> Event:
    """Normalize the one approved minor extension. Preserve annotations in raw Bronze bytes."""
    result = row.copy()
    if "schema_minor" in result:
        integer(result.pop("schema_minor"), "schema_minor", 1, 1)
        note = result.pop("provider_note", None)
        if note is not None and not isinstance(note, str):
            raise ValueError("provider_note must be nullable text")
    validate(result)
    return result


def migrate_v2(row: Event) -> Event:
    """Explicit offline migration for the v2 ID rename. Never auto-accept major changes."""
    result = row.copy()
    integer(result.get("schema_version"), "schema_version", 2, 2)
    if "event_id" in result or "provider_event_id" not in result:
        raise ValueError("ambiguous v2 identity")
    result["event_id"] = result.pop("provider_event_id")
    result["schema_version"] = 1
    validate(result)
    return result
