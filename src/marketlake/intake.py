"""Bounded physical-row decoding and exclusive classification."""

from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from json import JSONDecodeError

from .contracts import MINUTE_NS, Event, integer, price, validate
from .manifests import Batch, canonical, decode, digest

IDENTITY = ("source", "venue", "event_id")
KEY = (*IDENTITY, "revision")
Revision = tuple[str, str, str, int]
OUTCOMES = ("accepted", "duplicate", "conflict", "invalid")


@dataclass
class Record:
    file_sha: str
    source_path: str
    row_num: int
    raw: bytes
    event: Event | None = None
    fingerprint: str | None = None
    outcome: str = "invalid"
    reason: str | None = None

    def key(self) -> Revision:
        if self.event is None:
            raise ValueError("invalid row has no logical key")
        e = self.event
        return (
            str(e["source"]),
            str(e["venue"]),
            str(e["event_id"]),
            integer(e["revision"], "revision"),
        )


def parse_record(record: Record) -> None:
    try:
        event = decode(record.raw)
        validate(event)
    except UnicodeDecodeError:
        record.reason = "INVALID_UTF8"
    except (JSONDecodeError, RecursionError):
        record.reason = "MALFORMED_JSON"
    except ValueError as error:
        record.reason = "CONTRACT:" + str(error)
    else:
        economic = event.copy()
        del economic["received_ts_ns"]
        for name in ("trade_price", "ask", "bid"):
            if event[name] is not None:
                economic[name] = f"{price(event[name]):.8f}"
        record.event = event
        record.fingerprint = digest(canonical(economic))


def decode_batch(batch: Batch, seen: set[str]) -> Iterator[Record]:
    for file in batch.files:
        if file.sha256 in seen:
            continue
        for number, raw in enumerate(file.lines(), 1):
            record = Record(file.sha256, file.path, number, raw)
            parse_record(record)
            yield record


def classify(records: list[Record], prior: Iterable[tuple[Revision, str]]) -> None:
    """Two passes keep a later disagreement from silently blessing the first row."""
    previous: set[Revision] = set()
    variants: dict[Revision, set[str]] = {}
    for key, fingerprint in prior:
        previous.add(key)
        variants.setdefault(key, set()).add(fingerprint)
    for row in records:
        if row.fingerprint is not None:
            variants.setdefault(row.key(), set()).add(row.fingerprint)
    for row in records:
        if row.event is None:
            continue
        key = row.key()
        if len(variants[key]) > 1:
            row.outcome, row.reason = "conflict", "REVISION_CONFLICT"
        elif key in previous:
            row.outcome = "duplicate"
        else:
            row.outcome = "accepted"
            previous.add(key)


def delay_bucket(delay: int) -> str:
    if delay < 0:
        return "skew"
    if delay > 7 * 1440 * MINUTE_NS:
        return "backfill"
    if delay > 5 * MINUTE_NS:
        return "late"
    return "on_time"
