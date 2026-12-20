"""Load one locally approved publication. Use a dedicated local PostgreSQL database."""

import argparse
import json
from pathlib import Path

import psycopg

from marketlake.postgres import initialize, publish_postgres


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--socket", type=Path, required=True, help="local Unix socket directory")
    parser.add_argument("--database", required=True)
    parser.add_argument("--schema", required=True)
    parser.add_argument("--publication", default="current")
    parser.add_argument("--initialize", action="store_true")
    args = parser.parse_args()
    if not args.socket.is_absolute() or not args.socket.is_dir() or "," in str(args.socket):
        parser.error("provide an absolute local socket directory")
    with psycopg.connect(
        host=str(args.socket), dbname=args.database, autocommit=True, connect_timeout=5
    ) as db:
        if args.initialize:
            initialize(db, args.schema)
        result = publish_postgres(db, args.schema, args.root, args.publication)
        print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
