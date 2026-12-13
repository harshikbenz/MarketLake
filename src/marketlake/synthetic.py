"""Seeded contract fixtures. Prices are illustrative, not a market model."""

from collections.abc import Iterator
from random import Random

from .contracts import START_NS, STOP_NS, Event, integer
from .manifests import MAX_ROWS, canonical

DAY_NS = 86_400_000_000_000


def generate(config: Event) -> Iterator[bytes]:
    seed = integer(config["seed"], "seed")
    rng = Random(seed)
    count = integer(config["rows"], "rows", 0, MAX_ROWS)
    instruments = integer(config["instruments"], "instruments", 1)
    days = integer(config["days"], "days", 1)
    start = integer(config["start_ns"], "start_ns", START_NS, STOP_NS - days * DAY_NS)
    if start % DAY_NS:
        raise ValueError("start must be UTC midnight")
    for i in range(count):
        event_ns = start + i * (days * DAY_NS - 1_000_000) // count
        cents = rng.randint(9900, 10100)
        qty = rng.randint(1, 100)
        quote = (i // instruments) % 2 == 1
        price = f"{cents // 100}.{cents % 100:02}"
        ask = f"{(cents + 1) // 100}.{(cents + 1) % 100:02}"
        yield canonical(
            {
                "schema_version": 1,
                "source": "synthetic",
                "venue": "SIM",
                "event_id": f"{seed}-{event_ns}-{i}",
                "source_seq": i,
                "instrument_id": f"I{i % instruments + 1}",
                "revision": 0,
                "event_type": "QUOTE" if quote else "TRADE",
                "operation": "UPSERT",
                "event_ts_ns": event_ns,
                "received_ts_ns": event_ns + rng.randrange(1_000_000),
                "trade_price": None if quote else price,
                "trade_qty": None if quote else qty,
                "bid": price if quote else None,
                "ask": ask if quote else None,
                "bid_qty": qty if quote else None,
                "ask_qty": qty + 1 if quote else None,
            }
        )
