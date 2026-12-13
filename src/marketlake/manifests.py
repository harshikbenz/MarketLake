"""Immutable, bounded JSONL source batches. Validate bytes before touching the lake."""

import hashlib
import json
import os
import re
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from pathlib import Path
from tempfile import NamedTemporaryFile

from .contracts import Event, integer

MAX_ROWS = 100_000
MAX_BYTES = 128 * 1024 * 1024


def canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _unique(pairs: list[tuple[str, object]]) -> Event:
    result: Event = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("DUPLICATE_KEY")
        result[key] = value
    return result


def decode(data: bytes) -> Event:
    value = json.loads(data.decode("utf-8"), object_pairs_hook=_unique)
    if not isinstance(value, dict):
        raise ValueError("EXPECTED_OBJECT")
    return value


@dataclass(frozen=True)
class SourceFile:
    path: str
    sha256: str
    data: bytes
    rows: int

    def lines(self) -> Iterator[bytes]:
        # Split on LF only. Keep CR, invalid UTF-8 and blank records for forensic review.
        if self.data:
            yield from self.data.removesuffix(b"\n").split(b"\n")


@dataclass(frozen=True)
class Batch:
    batch_id: str
    files: tuple[SourceFile, ...]


def validate_manifest(path: Path) -> Batch:
    manifest = decode(path.read_bytes())
    if manifest.keys() != {"schema_version", "files"}:
        raise ValueError("manifest fields")
    integer(manifest["schema_version"], "manifest schema", 1, 1)
    entries = manifest["files"]
    if not isinstance(entries, list) or not entries:
        raise ValueError("expected nonempty files list")
    files: list[SourceFile] = []
    seen: set[str] = set()
    remaining_bytes, remaining_rows = MAX_BYTES, MAX_ROWS
    for entry in entries:
        if not isinstance(entry, dict) or entry.keys() != {"path", "sha256", "rows"}:
            raise ValueError("file entry fields")
        name = entry["path"]
        if not isinstance(name, str) or not re.fullmatch(
            r"[A-Za-z0-9_-][A-Za-z0-9._-]*\.jsonl", name
        ):
            raise ValueError("unsafe source name")
        source = path.parent / name
        if source.is_symlink() or not source.is_file():
            raise ValueError("expected regular source file")
        with source.open("rb") as stream:
            data = stream.read(remaining_bytes + 1)
        if len(data) > remaining_bytes:
            raise ValueError("batch byte limit")
        remaining_bytes -= len(data)
        sha = digest(data)
        if sha != entry["sha256"] or sha in seen:
            raise ValueError("mismatched or repeated digest")
        seen.add(sha)
        count = integer(entry["rows"], "rows", 0, remaining_rows)
        if count != data.count(b"\n") + int(bool(data) and not data.endswith(b"\n")):
            raise ValueError("row count mismatch")
        remaining_rows -= count
        files.append(SourceFile(name, sha, data, count))
    return Batch(digest(canonical(manifest)), tuple(files))


def _create(path: Path, data: bytes) -> None:
    """Publish a complete file without replacing an existing source."""
    with NamedTemporaryFile(dir=path.parent) as tmp:
        tmp.write(data)
        tmp.flush()
        try:
            os.link(tmp.name, path)
        except FileExistsError:
            if path.is_symlink() or path.read_bytes() != data:
                raise ValueError(f"immutable input differs at {path}") from None


def write_batch(directory: Path, rows: Iterable[bytes]) -> Path:
    directory.mkdir(parents=True, exist_ok=True)
    data = bytearray()
    for index, row in enumerate(rows, 1):
        if b"\n" in row or index > MAX_ROWS or len(data) + len(row) + 1 > MAX_BYTES:
            raise ValueError("invalid line or batch limit exceeded")
        data.extend(row)
        data.append(10)
    content = bytes(data)
    entry = {"path": "events.jsonl", "rows": content.count(b"\n"), "sha256": digest(content)}
    _create(directory / "events.jsonl", content)
    path = directory / "manifest.json"
    _create(path, canonical({"schema_version": 1, "files": [entry]}) + b"\n")
    return path
