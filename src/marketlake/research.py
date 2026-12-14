"""Research SQL against explicitly pinned, approved synthetic publications."""

import argparse
import json
from pathlib import Path
from typing import Any

import duckdb

from .contracts import integer
from .snapshots import read_snapshot

SQL = Path(__file__).resolve().parents[2] / "sql/research"
REQUIRED = {
    "minutes": ("venue", "instrument", "start_minute", "end_minute"),
    "ranking": ("venue", "day"),
    "coverage": ("venue", "day"),
    "changes": ("before",),
    "panel": ("cutoff",),
}


def query(
    db: duckdb.DuckDBPyConnection, root: Path, publication: str, name: str, **args: Any
) -> duckdb.DuckDBPyRelation:
    if name not in REQUIRED or set(args) != set(REQUIRED[name]):
        raise ValueError("unexpected query or missing arguments")
    meta = read_snapshot(root, publication)
    pid = meta["publication_id"]

    def register(table: str, key: str, view: str) -> None:
        path = root / "publications" / key / f"{table}.parquet"
        db.read_parquet(str(path)).create_view(view, replace=True)

    for table in ("minutes", "daily", "quotes"):
        register(table, pid, table)
    if name == "changes":
        if args["before"] == "current":
            raise ValueError("pin the earlier publication by ID")
        prior = read_snapshot(root, args.pop("before"))
        register("minutes", prior["publication_id"], "previous_minutes")
        args.update(before_id=prior["publication_id"], after_id=pid)
    if name == "panel":
        args["available"] = integer(meta["available_at_ns"], "available")
    for arg in ("start_minute", "end_minute", "day", "cutoff"):
        if arg in args:
            integer(args[arg], arg)
    if name == "minutes" and args["end_minute"] <= args["start_minute"]:
        raise ValueError("empty or reversed range")
    return db.sql((SQL / f"{name}.sql").read_text(), params=args)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("name", choices=REQUIRED)
    parser.add_argument("--lake", type=Path, default=Path("work/research"))
    parser.add_argument("--publication", required=True)
    parser.add_argument("--output", type=Path)
    for field in sorted(set().union(*REQUIRED.values())):
        parser.add_argument(
            "--" + field.replace("_", "-"),
            type=str if field in ("venue", "instrument", "before") else int,
        )
    options = vars(parser.parse_args())
    name = options.pop("name")
    root = options.pop("lake")
    publication = options.pop("publication")
    output = options.pop("output")
    with duckdb.connect() as db:
        result = query(
            db, root, publication, name, **{k: v for k, v in options.items() if v is not None}
        )
        if output:
            if output.exists() or output.is_symlink():
                raise FileExistsError(output)
            output.parent.mkdir(parents=True, exist_ok=True)
            result.write_parquet(str(output))
        else:
            for row in result.fetchall():
                print(json.dumps(dict(zip(result.columns, row, strict=True)), default=str))


if __name__ == "__main__":
    main()
