"""Bounded, exact publication comparison. Importing this module never connects to a service."""

import hashlib
import re
from decimal import Decimal
from pathlib import Path
from typing import Any

from .contracts import integer
from .manifests import canonical, decode, digest

PROJECT = Path(__file__).resolve().parents[2]
SQL = PROJECT / "sql" / "snowflake"
COMMON = ("venue", "instrument_id", "day_bucket")
PRICE = ("open", "high", "low", "close", "trade_count", "volume", "notional")
COLUMNS = {
    "minutes": (*COMMON, "minute_bucket", *PRICE, "vwap", "publication_id"),
    "daily": (*COMMON, *PRICE, "active_minutes", "vwap", "publication_id"),
    "quotes": (
        *COMMON,
        "minute_bucket",
        "quote_count",
        "min_spread",
        "max_spread",
        "event_weighted_mean_spread",
        "publication_id",
    ),
}
TEXT = {"venue", "instrument_id", "publication_id"}
INTEGERS = {"minute_bucket", "day_bucket", "trade_count", "quote_count", "volume", "active_minutes"}
Row = tuple[Any, ...]
Dataset = dict[str, list[Row]]


def configuration(path: Path, live: bool = False) -> dict[str, Any]:
    cfg: dict[str, Any] = decode(path.read_bytes())
    if not re.fullmatch(r"MARKETLAKE_[A-Z0-9_]{1,40}", cfg["namespace"]):
        raise ValueError("expected isolated MARKETLAKE_ namespace")
    if not re.fullmatch(
        r"/Volumes/[A-Za-z0-9_-]+/[A-Za-z0-9_-]+/[A-Za-z0-9_-]+/" + cfg["namespace"].lower(),
        cfg["volume_prefix"],
    ):
        raise ValueError("invalid dedicated volume prefix")
    integer(cfg["max_rows"], "row cap", 1, 100000)
    integer(cfg["timeout_seconds"], "timeout", 1, 3600)
    if live:
        if not all(
            isinstance(cfg[k], str) and cfg[k].strip()
            for k in ("workspace_host", "snowflake_account", "database", "warehouse", "currency")
        ):
            raise ValueError("fill in named accounts, warehouse and budget currency first")
        if cfg["volume_prefix"].startswith("/Volumes/example/"):
            raise ValueError("replace the example volume before live use")
        if not re.fullmatch(r"https://[A-Za-z0-9.-]+/?", cfg["workspace_host"]):
            raise ValueError("expected HTTPS workspace host")
        spend = cfg["max_spend"]
        if type(spend) not in (int, float) or not Decimal(str(spend)).is_finite() or spend <= 0:
            raise ValueError("positive approved spend required")
    return cfg


def declarations(name: str) -> str:
    def dtype(col: str) -> str:
        if col in TEXT:
            return "VARCHAR"
        if col in INTEGERS:
            return "NUMBER(19,0)"
        return "NUMBER(38,8)" if col == "notional" else "NUMBER(18,8)"

    return ", ".join(f'"{c.upper()}" {dtype(c)} NOT NULL' for c in COLUMNS[name])


def encoded(name: str, rows: list[Row], pid: str) -> list[bytes]:
    """Compare typed fields without floats, SQL collation differences or native database hashes."""
    keys = set()
    lines = []
    for row in rows:
        if len(row) != len(COLUMNS[name]) or row[-1] != pid:
            raise ValueError("publication or column mismatch")
        # The day bucket is ancillary for minute-grain tables.
        key = (row[0], row[1], row[2] if name == "daily" else row[3])
        if key in keys:
            raise ValueError("duplicate business key")
        keys.add(key)
        fields: list[object] = []
        for col, value in zip(COLUMNS[name], row, strict=True):
            if col in TEXT:
                if not isinstance(value, str):
                    raise ValueError("expected non-null string")
                fields.append(value)
            elif col in INTEGERS:
                if isinstance(value, Decimal) and value.is_finite() and value == int(value):
                    value = int(value)
                fields.append(integer(value, col))
            else:
                if (
                    not isinstance(value, Decimal)
                    or not value.is_finite()
                    or Decimal(f"{value:.8f}") != value
                ):
                    raise ValueError("expected exact decimal")
                fields.append(f"{value:.8f}")
        lines.append(canonical(fields) + b"\n")
    return sorted(lines)


def reconcile(reference: Dataset, candidate: Dataset, pid: str) -> dict[str, Any]:
    if set(reference) != set(COLUMNS) or set(candidate) != set(COLUMNS):
        raise ValueError("missing or extra table")
    report = {}
    for name in COLUMNS:
        expected = encoded(name, reference[name], pid)
        actual = encoded(name, candidate[name], pid)
        if expected != actual:
            raise ValueError(
                f"{name} differs: missing={len(set(expected) - set(actual))}, unexpected={len(set(actual) - set(expected))}"
            )
        report[name] = {"rows": len(actual), "sha256": hashlib.sha256(b"".join(actual)).hexdigest()}
    return report


def bundle(directory: Path, cap: int) -> tuple[dict[str, Any], Dataset]:
    import duckdb
    from jsonschema import validate  # type: ignore[import-untyped]

    manifest: dict[str, Any] = decode((directory / "manifest.json").read_bytes())
    validate(manifest, decode((PROJECT / "schemas/publication_v1.json").read_bytes()))
    if (
        manifest["validation"] != "PASSED"
        or set(manifest["exports"]) != set(COLUMNS)
        or not re.fullmatch("[a-f0-9]{32}", manifest["publication_id"])
    ):
        raise ValueError("invalid bundle")
    parent = manifest["parent_id"]
    if parent is not None and not re.fullmatch("[a-f0-9]{32}", parent):
        raise ValueError("invalid parent")
    records = {}
    remaining = cap
    with duckdb.connect() as db:
        for name, columns in COLUMNS.items():
            path = directory / f"{name}.parquet"
            meta = manifest["exports"][name]
            if digest(path.read_bytes()) != meta["sha256"] or meta["rows"] > remaining:
                raise ValueError("checksum or row limit")
            relation = db.read_parquet(str(path))
            if set(relation.columns) != set(columns) or relation.count("*").fetchone() != (
                meta["rows"],
            ):
                raise ValueError("schema or row count mismatch")
            records[name] = relation.project(",".join(f'"{c}"' for c in columns)).fetchall()
            remaining -= meta["rows"]
    return manifest, records


def compare_readers(directory: Path, cap: int = 100000) -> dict[str, Any]:
    """Compare DuckDB with PyArrow for a bounded local bundle."""
    import pyarrow.parquet as pq  # type: ignore[import-untyped]

    manifest, rows = bundle(directory, cap)
    alternate = {
        name: [
            tuple(r[c] for c in cols)
            for r in pq.ParquetFile(directory / f"{name}.parquet").read().to_pylist()
        ]
        for name, cols in COLUMNS.items()
    }
    return reconcile(rows, alternate, manifest["publication_id"])
