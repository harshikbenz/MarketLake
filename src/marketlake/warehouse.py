"""Single-publisher Snowflake protocol for a verified, bounded export."""

from pathlib import Path
from typing import Any

from .bridge import COLUMNS, SQL, Dataset, bundle, declarations, reconcile
from .manifests import canonical, digest


def pointer(cursor: Any, namespace: str) -> tuple[str | None, str | None]:
    cursor.execute(
        f"SELECT publication_id, manifest_hash FROM {namespace}_SERVE.active_publication WHERE dataset_name='market'"
    )
    rows = cursor.fetchall()
    if len(rows) != 1:
        raise ValueError("expected exactly one control row")
    return rows[0][0], rows[0][1]


def setup(cursor: Any, namespace: str) -> None:
    for statement in (SQL / "setup.sql").read_text().format(namespace=namespace).split(";"):
        if statement.strip():
            cursor.execute(statement)
    for name in COLUMNS:
        ddl = declarations(name)
        cursor.execute(f"CREATE TABLE IF NOT EXISTS {namespace}_SERVE.{name} ({ddl})")
        cursor.execute(f"""CREATE VIEW IF NOT EXISTS {namespace}_SERVE.current_{name} AS
            SELECT a.* FROM {namespace}_SERVE.{name} a JOIN {namespace}_SERVE.active_publication p
            ON a.publication_id=p.publication_id WHERE p.dataset_name='market'""")


def candidate(cursor: Any, namespace: str, pid: str, stage: bool = False) -> Dataset:
    result: Dataset = {}
    for name, cols in COLUMNS.items():
        projection = ", ".join(f'"{c.upper()}"' for c in cols)
        if stage:
            cursor.execute(f"SELECT {projection} FROM {namespace}_STAGE.{name}")
        else:
            cursor.execute(
                f"SELECT {projection} FROM {namespace}_SERVE.{name} WHERE publication_id=%s", (pid,)
            )
        result[name] = cursor.fetchall()
    return result


def stage_files(cursor: Any, directory: Path, manifest: dict[str, Any], namespace: str) -> None:
    pid = manifest["publication_id"]
    for name in COLUMNS:
        table = f"{namespace}_STAGE.{name}"
        cursor.execute(f"CREATE OR REPLACE TEMPORARY TABLE {table} ({declarations(name)})")
        path = (directory / f"{name}.parquet").resolve()
        if digest(path.read_bytes()) != manifest["exports"][name]["sha256"]:
            raise ValueError("file changed after verification")
        uri = path.as_uri()
        if "%" in uri:
            raise ValueError("use a simple local path without whitespace for PUT")
        cursor.execute(
            f"PUT '{uri}' @{namespace}_STAGE.ML_FILES/{pid}/ AUTO_COMPRESS=FALSE OVERWRITE=TRUE"
        )
        uploads = cursor.fetchall()
        # A retry can find the same object. FORCE reloads it into a fresh table
        # and publish_candidate still compares every typed field before INSERT.
        if len(uploads) != 1 or uploads[0][6] not in {"UPLOADED", "SKIPPED"}:
            raise ValueError("PUT did not stage exactly one file")
        cursor.execute(
            (SQL / "copy.sql")
            .read_text()
            .format(namespace=namespace, table=name, pid=pid, file=path.name)
        )
        loads = cursor.fetchall()
        if (
            len(loads) != 1
            or loads[0][1] != "LOADED"
            or loads[0][3] != manifest["exports"][name]["rows"]
            or loads[0][5]
        ):
            raise ValueError(f"COPY rejected for {name}")


def publish_candidate(
    cursor: Any,
    namespace: str,
    manifest: dict[str, Any],
    expected: Dataset,
    fail_at: str | None = None,
) -> dict[str, Any]:
    pid = manifest["publication_id"]
    parent = manifest["parent_id"]
    checksum = digest(canonical(manifest))
    active, prior_hash = pointer(cursor, namespace)
    if active == pid:
        if prior_hash != checksum:
            raise ValueError("active ID has a different manifest")
        return reconcile(expected, candidate(cursor, namespace, pid), pid)
    if active != parent:
        raise ValueError("stale parent")
    reconcile(expected, candidate(cursor, namespace, pid, stage=True), pid)
    # Never rewrite an older approved ID. All pending inserts roll back with the pointer.
    if any(candidate(cursor, namespace, pid).values()):
        raise ValueError("publication ID already in use")
    cursor.execute("BEGIN")
    try:
        for name in COLUMNS:
            cursor.execute(
                f"INSERT INTO {namespace}_SERVE.{name} SELECT * FROM {namespace}_STAGE.{name}"
            )
        report = reconcile(expected, candidate(cursor, namespace, pid), pid)
        cursor.execute(
            (SQL / "publish.sql").read_text().format(namespace=namespace), (pid, checksum, parent)
        )
        if cursor.rowcount != 1:
            raise ValueError("conditional approval failed")
        cursor.execute("COMMIT")
    except Exception:
        cursor.execute("ROLLBACK")
        raise
    if fail_at == "after_switch":
        raise RuntimeError("lost acknowledgement")
    return report


def load(
    connection: Any,
    directory: Path,
    cfg: dict[str, Any],
    fail_at: str | None = None,
    *,
    trusted_sha: str | None = None,
) -> dict[str, Any]:
    manifest, expected = bundle(directory, cfg["max_rows"])
    if trusted_sha is not None and digest(canonical(manifest)) != trusted_sha:
        raise ValueError("manifest changed after verification")
    pid = manifest["publication_id"]
    namespace = cfg["namespace"]
    with connection.cursor() as cursor:
        cursor.execute("ALTER SESSION SET TIMEZONE='UTC', ERROR_ON_NONDETERMINISTIC_MERGE=TRUE")
        cursor.execute(f"ALTER SESSION SET STATEMENT_TIMEOUT_IN_SECONDS={cfg['timeout_seconds']}")
        cursor.execute("ALTER SESSION SET QUERY_TAG=%s", (f"MarketLake/{pid}",))
        setup(cursor, namespace)
        active, _ = pointer(cursor, namespace)
        if active != pid:
            if active != manifest["parent_id"]:
                raise ValueError("stale parent")
            stage_files(cursor, directory, manifest, namespace)
            if fail_at == "after_load":
                raise RuntimeError("interrupted after load")
        metrics = publish_candidate(cursor, namespace, manifest, expected, fail_at)
        if pointer(cursor, namespace) != (pid, digest(canonical(manifest))):
            raise ValueError("approval could not be verified")
        return {
            "publication_id": pid,
            "tables": metrics,
            "query_id": cursor.sfqid,
            "query_tag": f"MarketLake/{pid}",
        }
