"""Immutable Binance spot inputs and per-symbol UTC publication checks."""

import hashlib
import os
import re
import shutil
import subprocess
from datetime import date, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
from zipfile import ZipFile

from .binance import BASE
from .manifests import canonical, decode, digest

PINS = Path(__file__).resolve().parents[2] / "configs/spot.json"
MAX_ZIP = 256_000_000
MAX_CSV = 2_000_000_000
VERSION = "binance-spot-1"


def check_symbol(symbol: str) -> str:
    if not re.fullmatch(r"[A-Z0-9]{4,24}", symbol):
        raise ValueError("expected an uppercase Binance spot symbol")
    return symbol


def plan(symbols: list[str], start: date, end: date, today: date) -> list[tuple[str, date]]:
    if not symbols or len(set(symbols)) != len(symbols):
        raise ValueError("specify distinct symbols")
    if start > end or start.year < 2017 or end >= today or end.year > 2099:
        raise ValueError("expected a non-empty range of closed UTC days")
    return [
        (check_symbol(symbol), start + timedelta(days=i))
        for i in range((end - start).days + 1)
        for symbol in symbols
    ]


def checksum(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _download(url: str, target: Path, limit: int) -> None:
    subprocess.run(
        [
            "curl",
            "--silent",
            "--show-error",
            "--fail",
            "--retry",
            "2",
            "--max-time",
            "300",
            "--max-filesize",
            str(limit),
            "--output",
            str(target),
            url,
        ],
        check=True,
        timeout=930,
    )
    if not 0 < target.stat().st_size <= limit:
        raise ValueError("download size outside bounds")


def sources(root: Path, symbol: str, day: date, fetch: bool) -> dict[str, str]:
    """Cache both archives. The first verified checksum becomes the local pin."""
    check_symbol(symbol)
    cache = root / "cache"
    cache.mkdir(parents=True, exist_ok=True)
    pins = decode(PINS.read_bytes())
    result = {}
    for kind, prefix in (("trades", f"trades/{symbol}"), ("1m", f"klines/{symbol}/1m")):
        name = f"{symbol}-{kind}-{day}.zip"
        url = BASE + prefix + "/" + name
        archive = cache / name
        side = cache / (name + ".CHECKSUM")
        with TemporaryDirectory(dir=cache) as tmp:
            check = side if side.exists() else Path(tmp) / side.name
            data = archive if archive.exists() else Path(tmp) / name
            if check.is_symlink() or data.is_symlink():
                raise ValueError("unexpected cache symlink")
            if fetch and check != side:
                _download(url + ".CHECKSUM", check, 4096)
            fields = check.read_text(encoding="ascii").split()
            if len(fields) != 2 or fields[1] != name or not re.fullmatch("[a-f0-9]{64}", fields[0]):
                raise ValueError("invalid publisher checksum")
            sha = fields[0]
            if pins.get(name, sha) != sha:
                raise ValueError("pinned archive changed")
            if fetch and data != archive:
                _download(url, data, MAX_ZIP)
            if data.stat().st_size > MAX_ZIP or checksum(data) != sha:
                raise ValueError(f"archive checksum mismatch for {name}")
            if check != side:
                os.link(check, side)
            if data != archive:
                os.link(data, archive)
            result[name] = sha
    return result


def unpack(archive: Path, output: Path) -> None:
    """Stream a single CSV into a private staging path without trusting ZIP paths."""
    with ZipFile(archive) as z:
        if z.namelist() != [archive.stem + ".csv"] or not 0 < z.infolist()[0].file_size <= MAX_CSV:
            raise ValueError("unexpected trade archive contents")
        with z.open(z.infolist()[0]) as src, output.open("xb") as dst:
            shutil.copyfileobj(src, dst, 1024 * 1024)


def partition(root: Path, symbol: str, day: date) -> Path:
    return root / "published" / check_symbol(symbol) / day.isoformat()


def inventory(folder: Path) -> dict[str, str]:
    files = [folder / "minutes.parquet"]
    files.extend(
        p for p in (folder / "silver").rglob("*") if p.is_file() and not p.name.startswith(".")
    )
    return {p.relative_to(folder).as_posix(): checksum(p) for p in sorted(files)}


def identity(symbol: str, day: date, inputs: dict[str, str]) -> str:
    return digest(canonical([VERSION, symbol, str(day), inputs]))


def verified(root: Path, symbol: str, day: date, inputs: dict[str, str]) -> dict[str, Any]:
    folder = partition(root, symbol, day)
    meta = decode((folder / "manifest.json").read_bytes())
    if (
        digest(canonical(meta)) != (folder / "manifest.sha256").read_text()
        or meta["publication"] != identity(symbol, day, inputs)
        or meta["symbol"] != symbol
        or meta["day"] != str(day)
        or meta["sources"] != inputs
        or meta["contract"] != VERSION
        or meta["files"] != inventory(folder)
    ):
        raise ValueError(f"published partition changed: {symbol} {day}")
    return meta


def study() -> list[tuple[str, date]]:
    pins = decode(PINS.read_bytes())
    return sorted(
        [
            (check_symbol(k.split("-")[0]), date.fromisoformat(k[-14:-4]))
            for k in pins
            if "-trades-" in k
        ],
        key=lambda pair: (pair[1], pair[0]),
    )


def check_range(folder: Path, first: int, last: int) -> None:
    """Disallow ID reuse across days of the same symbol, including out-of-order backfills."""
    for other in folder.parent.glob("????-??-??"):
        if other == folder:
            continue
        raw = (other / "manifest.json").read_bytes()
        if digest(raw) != (other / "manifest.sha256").read_text():
            raise ValueError("neighbor manifest changed")
        meta = decode(raw)
        if (other.name < folder.name and int(str(meta["max_id"])) >= first) or (
            other.name > folder.name and int(str(meta["min_id"])) <= last
        ):
            raise ValueError("overlapping or reversed trade IDs")


def advance(root: Path, symbol: str, day: date) -> None:
    with TemporaryDirectory(dir=root) as tmp:
        stage = Path(tmp) / "cursor"
        stage.write_bytes(canonical({"next": str(day)}))
        stage.replace(root / f"next-{check_symbol(symbol)}.json")


def due(root: Path, symbols: list[str], today: date) -> list[tuple[str, date]]:
    """Persist the first intended day before any network call. Retry missed days in order."""

    end = today - timedelta(days=2)
    plan(symbols, end, end, today)
    queue = []
    for symbol in symbols:
        cursor = root / f"next-{symbol}.json"
        if not cursor.exists():
            advance(root, symbol, end)
        start = date.fromisoformat(str(decode(cursor.read_bytes())["next"]))
        if start <= end:
            queue.extend(plan([symbol], start, end, today))
    return sorted(queue, key=lambda pair: (pair[1], pair[0]))
