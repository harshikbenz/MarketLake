"""Read pinned ETHBTC spot files. No download or exchange account on the offline path."""

import csv
import re
import subprocess
from collections import Counter
from collections.abc import Iterator
from datetime import date
from decimal import Decimal
from io import TextIOWrapper
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from zipfile import ZipFile

from .contracts import MINUTE_NS, integer, price
from .manifests import canonical, digest
from .synthetic import DAY_NS

BASE = "https://data.binance.vision/data/spot/daily/"
LOT = Decimal("0.00000001")
EPOCH = date(1970, 1, 1)
Bar = tuple[Decimal, Decimal, Decimal, Decimal, Decimal, int]


def archive(directory: Path, name: str, sha: str, fetch: bool) -> Path:
    if not re.fullmatch(r"ETHBTC-(trades|1m)-\d{4}-\d{2}-\d{2}\.zip", name):
        raise ValueError("unexpected archive")
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / name
    sidecar = directory / (name + ".CHECKSUM")

    def verify(target: Path) -> None:
        if target.name.endswith(".CHECKSUM"):
            if target.read_text().split() != [sha, name]:
                raise ValueError("publisher checksum changed")
        elif digest(target.read_bytes()) != sha:
            raise ValueError("archive checksum mismatch")

    for target in (sidecar, path):
        if fetch and not target.exists():
            prefix = "trades/ETHBTC/" if "-trades-" in name else "klines/ETHBTC/1m/"
            with TemporaryDirectory(dir=directory) as tmp:
                staged = Path(tmp) / target.name
                subprocess.run(
                    [
                        "curl",
                        "--fail",
                        "--show-error",
                        "--silent",
                        "--retry",
                        "2",
                        "--max-time",
                        "90",
                        "--max-filesize",
                        "8000000",
                        "--output",
                        str(staged),
                        BASE + prefix + target.name,
                    ],
                    check=True,
                )
                verify(staged)
                staged.rename(target)
        verify(target)
    return path


def records(path: Path) -> Iterator[list[str]]:
    with ZipFile(path) as z:
        if z.namelist() != [path.stem + ".csv"] or z.infolist()[0].file_size > 32_000_000:
            raise ValueError("unexpected archive contents")
        with z.open(z.namelist()[0]) as stream, TextIOWrapper(stream, encoding="ascii") as src:
            yield from csv.reader(src, strict=True)


def stamp(value: str, day: date) -> int:
    scale = 1000 if day.year >= 2025 else 1_000_000
    start = (day - EPOCH).days * DAY_NS
    return integer(int(value) * scale, "timestamp or unit", start, start + DAY_NS - 1)


def trade_lines(path: Path, day: date) -> Iterator[bytes]:
    seen = set()
    for ident, px, qty, _, ts, maker, best in records(path):
        seq = integer(int(ident), "trade ID")
        if seq in seen or maker not in {"True", "False"} or best not in {"True", "False"}:
            raise ValueError("duplicate trade ID or invalid flags")
        seen.add(seq)
        event = stamp(ts, day)
        price(px)
        lots = integer(int(price(qty) / LOT), "lots", 1)
        # Receipt is unavailable. This replay proxy must never feed a historical availability study.
        yield canonical(
            dict(
                schema_version=1,
                source="spot_archive",
                venue="BINANCE",
                event_id=f"ETHBTC-{seq}",
                revision=0,
                event_type="TRADE",
                operation="UPSERT",
                instrument_id="ETHBTC",
                event_ts_ns=event,
                source_seq=seq,
                received_ts_ns=event,
                trade_price=px,
                trade_qty=lots,
                bid=None,
                ask=None,
                bid_qty=None,
                ask_qty=None,
            )
        )


def candles(path: Path, day: date) -> dict[int, Bar]:
    result = {}
    for row in records(path):
        if len(row) != 12:
            raise ValueError("expected 12 kline fields")
        start = stamp(row[0], day)
        end = stamp(row[6], day)
        unit = 1000 if day.year >= 2025 else 1_000_000
        key = start // MINUTE_NS
        if start % MINUTE_NS or end + unit != start + MINUTE_NS or key in result:
            raise ValueError("duplicate or misaligned candle")
        result[key] = (
            price(row[1]),
            price(row[2]),
            price(row[3]),
            price(row[4]),
            Decimal(row[5]),
            integer(int(row[8]), "trade count"),
        )
    return result


def compare(actual: dict[int, Bar], official: dict[int, Bar], day: date) -> dict[str, Any]:
    start = (day - EPOCH).days * 1440
    counts = Counter(
        {k: 0 for k in ("matched", "no_trade", "missing_candle", "missing_bar", "different")}
    )
    issues = []
    previous = None
    if any(not start <= key < start + 1440 for key in set(actual) | set(official)):
        raise ValueError("minute outside archive")
    for key in range(start, start + 1440):
        a, b = actual.get(key), official.get(key)
        if b is None:
            status = "missing_candle"
        elif (
            a is None
            and b[5] == 0
            and b[4] == 0
            and len(set(b[:4])) == 1
            and (previous is None or previous == b[3])
        ):
            status = "no_trade"
        elif a is None:
            status = "missing_bar"
        elif a == b:
            status = "matched"
        else:
            status = "different"
        counts[status] += 1
        if status not in ("matched", "no_trade"):
            issues.append(dict(minute_bucket=key, status=status, spark=a, official=b))
        if b is not None:
            previous = b[3]
    return dict(counts=dict(counts), issues=issues)
