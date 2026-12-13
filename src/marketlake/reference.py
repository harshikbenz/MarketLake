"""Small in-memory oracle for the contract fixture. No storage or Spark dependencies."""

from collections.abc import Iterable
from decimal import ROUND_HALF_EVEN, Decimal, localcontext

from .contracts import MAX_I64, MINUTE_NS, Event, integer, price, validate


def resolve(rows: Iterable[Event], cutoff_ns: int) -> list[Event]:
    """Find visible winners, keeping disagreements until a higher revision resolves them."""
    winners: dict[tuple[str, ...], Event] = {}
    conflicts: set[tuple[str, ...]] = set()
    for row in rows:
        validate(row)
        if integer(row["received_ts_ns"], "received_ts_ns") > cutoff_ns:
            continue
        key = tuple(str(row[k]) for k in ("source", "venue", "event_id"))
        old = winners.get(key)
        revision = integer(row["revision"], "revision")
        if old is None or revision > integer(old["revision"], "revision"):
            winners[key] = row
            conflicts.discard(key)
        elif revision == old["revision"]:
            for field, value in row.items():
                if field == "received_ts_ns" or value == old[field]:
                    continue
                if field in ("trade_price", "bid", "ask") and None not in (value, old[field]):
                    if price(value) == price(old[field]):
                        continue
                conflicts.add(key)
                break
            # For exact repeats retain the earliest known receipt regardless of input order.
            if key not in conflicts and integer(row["received_ts_ns"], "receipt") < integer(
                old["received_ts_ns"], "receipt"
            ):
                winners[key] = row
    if conflicts:
        raise ValueError(f"conflicting revisions for {sorted(conflicts)}")
    return [winners[k] for k in sorted(winners) if winners[k]["operation"] == "UPSERT"]


def totals(events: Iterable[Event]) -> Event | None:
    """Summarize resolved trades for one venue, instrument and minute."""
    volume = 0
    group = None
    with localcontext() as ctx:
        # 38 digits of notional plus room to resolve an int64 denominator near a tie.
        ctx.prec = 64
        notional = Decimal(0)
        for event in events:
            if event["event_type"] != "TRADE":
                continue
            minute = integer(event["event_ts_ns"], "event_ts_ns") // MINUTE_NS
            key = (event["venue"], event["instrument_id"], minute)
            if group is not None and key != group:
                raise ValueError("expected one trade group")
            group = key
            qty = integer(event["trade_qty"], "trade_qty", 1)
            volume += qty
            # Silver exposes DECIMAL(18,8). The JSON wire contract still requires a string.
            value = event["trade_price"]
            notional += price(format(value, "f") if isinstance(value, Decimal) else value) * qty
            if volume > MAX_I64 or notional >= 10**30:
                raise OverflowError("aggregate outside storage contract")
        if not volume:
            return None
        vwap = (notional / volume).quantize(Decimal("0.00000001"), rounding=ROUND_HALF_EVEN)
        return {"volume": volume, "notional": f"{notional:.8f}", "vwap": f"{vwap:.8f}"}
