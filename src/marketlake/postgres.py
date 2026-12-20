"""Atomic publication of approved lake snapshots into an isolated PostgreSQL schema."""

import re
from pathlib import Path
from typing import Any, Literal

import psycopg
from psycopg import sql
from psycopg.pq import TransactionStatus

from .bridge import COLUMNS, PROJECT, Dataset, bundle, reconcile
from .manifests import canonical, digest
from .snapshots import control, read_snapshot


def _begin(db: psycopg.Connection[Any], schema: str) -> None:
    if not db.autocommit or db.info.transaction_status != TransactionStatus.IDLE:
        raise ValueError("use an idle autocommit connection, the publisher owns its transaction")
    if not re.fullmatch(r"marketlake_[a-z0-9_]{1,40}", schema):
        raise ValueError("expected a dedicated marketlake_ schema")


def _select_schema(cur: psycopg.Cursor[Any], schema: str) -> None:
    cur.execute(sql.SQL("SET LOCAL search_path TO {}, pg_temp").format(sql.Identifier(schema)))
    cur.execute("SELECT current_schema()")
    if cur.fetchone() != (schema,):
        raise ValueError("missing project schema")


def initialize(db: psycopg.Connection[Any], schema: str) -> None:
    """Bootstrap once. Refuse an existing schema instead of altering it."""
    _begin(db, schema)
    with db.transaction(), db.cursor() as cur:
        cur.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        _select_schema(cur, schema)
        cur.execute((PROJECT / "sql/postgres/schema.sql").read_text())


def _transfer(cur: psycopg.Cursor[Any], pid: str, rows: Dataset, load: bool) -> Dataset:
    actual: Dataset = {}
    for table, columns in COLUMNS.items():
        name = sql.Identifier(table)
        fields = sql.SQL(",").join(map(sql.Identifier, columns))
        if load:
            with cur.copy(sql.SQL("COPY {} ({}) FROM STDIN").format(name, fields)) as copy:
                for row in rows[table]:
                    copy.write_row(row)
        cur.execute(
            sql.SQL("SELECT {} FROM {} WHERE publication_id=%s").format(fields, name), (pid,)
        )
        actual[table] = cur.fetchall()
    return actual


def publish_postgres(
    db: psycopg.Connection[Any],
    schema: str,
    root: Path,
    publication: str = "current",
    *,
    fault: Literal["after_load", "after_commit"] | None = None,
) -> dict[str, Any]:
    """Serialize writers on one pointer. Only matching immutable snapshots can be retried."""
    _begin(db, schema)
    approved = read_snapshot(root, publication)
    pid = approved["publication_id"]
    manifest, rows = bundle(root / "publications" / pid, cap=100_000)
    sha = digest(canonical(manifest))
    if manifest != approved or sha != control(root)["approved"][pid]:
        raise ValueError("approval changed during read")
    with db.transaction(), db.cursor() as cur:
        _select_schema(cur, schema)
        cur.execute("SET LOCAL lock_timeout = '5s'")
        cur.execute("SELECT publication_id FROM active WHERE singleton FOR UPDATE")
        pointer = cur.fetchone()
        if pointer is None:
            raise ValueError("missing publication pointer")
        retry = pointer[0] == pid
        if retry:
            cur.execute(
                "SELECT manifest_sha256, parent_id, available_at_ns FROM publications "
                "WHERE publication_id=%s",
                (pid,),
            )
            if cur.fetchone() != (sha, manifest["parent_id"], manifest["available_at_ns"]):
                raise ValueError("approval metadata mismatch")
        else:
            if pointer[0] != manifest["parent_id"]:
                raise ValueError("stale or missing parent")
            cur.execute(
                "INSERT INTO publications (publication_id,parent_id,manifest_sha256,available_at_ns)"
                " VALUES (%s,%s,%s,%s)",
                (pid, manifest["parent_id"], sha, manifest["available_at_ns"]),
            )
        actual = _transfer(cur, pid, rows, load=not retry)
        if fault == "after_load":
            raise RuntimeError("injected after_load")
        checks = reconcile(rows, actual, pid)
        if not retry:
            cur.execute(
                "UPDATE active SET publication_id=%s WHERE singleton "
                "AND publication_id IS NOT DISTINCT FROM %s",
                (pid, pointer[0]),
            )
            if cur.rowcount != 1:
                raise ValueError("publication pointer changed")
    if fault == "after_commit":
        raise RuntimeError("injected after_commit")
    return {
        "publication_id": pid,
        "status": "unchanged" if retry else "published",
        "tables": checks,
    }
