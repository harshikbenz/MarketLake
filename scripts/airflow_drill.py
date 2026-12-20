"""Inside the disposable Compose project, supervise and observe the real scheduler."""

import json
import os
import signal
import socket
import subprocess
import time
from contextlib import ExitStack
from importlib.metadata import version
from pathlib import Path

import psycopg2

ROOT = Path(os.environ["ML_ROOT"])
FIRST, LAST = os.environ["ML_FIRST_DAY"], os.environ["ML_LAST_DAY"]
DAG = "marketlake_daily"


def require(condition, detail):
    if not condition:
        raise RuntimeError(detail)


def fixture(action):
    subprocess.run(
        ["/opt/engine/bin/python", "scripts/airflow_fixture.py", action],
        env=dict(os.environ, PYTHONPATH="/project/src"),
        check=True,
        timeout=60,
    )


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=15)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait()


def query(meta, sql, params=()):
    role, name, key = (
        ("orchestrator", "airflow", "ML_META_PASSWORD")
        if meta
        else ("publisher", "market", "ML_DB_PASSWORD")
    )
    db = psycopg2.connect(
        host="db", user=role, dbname=name, password=os.environ[key], connect_timeout=8
    )
    try:
        with db.cursor() as cur:
            cur.execute(sql, params)
            return cur.fetchall()
    finally:
        db.close()


def wait_for(day, backfill, services):
    previous = None
    until = time.monotonic() + 480
    while time.monotonic() < until:
        require(all(proc.poll() is None for proc in services), "Airflow service exited")
        errors = query(True, "SELECT stacktrace FROM import_error LIMIT 1")
        require(not errors, f"DAG import error {errors}")
        rows = query(
            True,
            """
            SELECT run_type, state, backfill_id FROM dag_run
            WHERE dag_id=%s AND logical_date=%s::date AT TIME ZONE 'UTC'
            AND (backfill_id IS NOT NULL) = %s
        """,
            (DAG, day, backfill),
        )
        if rows != previous:
            print("Scheduler", day, rows)
            previous = rows
        if rows and rows[0][1] in ("success", "failed"):
            return rows[0]
        time.sleep(2)
    raise TimeoutError(f"no final state for {day}")


def visible():
    return query(
        False,
        """
        SELECT publication_id, (SELECT count(*) FROM marketlake_daily.publications),
               (SELECT count(*) FROM marketlake_daily.current_minutes),
               (SELECT count(*) FROM marketlake_daily.current_daily),
               (SELECT count(*) FROM marketlake_daily.current_quotes)
        FROM marketlake_daily.active
    """,
    )[0]


def events():
    return [json.loads(p.read_bytes()) for p in sorted((ROOT / "events").glob("*.json"))]


def exercise(services):
    first = wait_for(FIRST, False, services)
    require(first[:2] == ("scheduled", "success"), "scheduled publication failed")
    stale = wait_for(LAST, False, services)
    require(stale[:2] == ("scheduled", "failed"), "missing stale-day failure")
    initial = visible()
    require(initial[1:] == (1, 1440, 1, 1440), f"unexpected initial state {initial}")
    notices = events()
    rejected = [e for e in notices if e["day"] == LAST]
    require(
        len(rejected) == 1
        and rejected[0].get("reason") == "STALE"
        and "stale QUOTE" in rejected[0]["detail"],
        "wrong failure or stale input leaked",
    )
    serves = [e for e in notices if e["task"] == "serve" and e["day"] == FIRST]
    require(
        [(e["attempt"], e["state"]) for e in serves] == [(1, "failed"), (2, "success")]
        and serves[1]["result"]["status"] == "unchanged"
        and serves[1]["result"]["token"] == initial[0],
        "no verified post-commit retry",
    )
    print("Retry recovered and stale input blocked", rejected[0]["detail"])
    fixture("repair")
    subprocess.run(
        [
            "airflow",
            "backfill",
            "create",
            "--dag-id",
            DAG,
            "--from-date",
            LAST,
            "--to-date",
            LAST + "T23:59:59+00:00",
            "--reprocess-behavior",
            "failed",
            "--max-active-runs",
            "1",
        ],
        check=True,
        timeout=90,
    )
    repaired = wait_for(LAST, True, services)
    require(repaired[:2] == ("backfill", "success"), "Airflow backfill failed")
    final = visible()
    require(final[0] != initial[0] and final[1:] == (2, 2880, 2, 2880), f"bad repair {final}")
    require(
        query(
            False,
            "SELECT parent_id FROM marketlake_daily.publications WHERE publication_id=%s",
            (final[0],),
        )
        == [(initial[0],)],
        "wrong parent",
    )
    state = json.loads((ROOT / "lake/control.json").read_bytes())
    require(
        state["active"] == final[0]
        and set(state["approved"]) == {initial[0], final[0]}
        and not state["pending"]
        and not state["running"],
        "lake diverged",
    )
    require(
        [
            e["result"]["token"]
            for e in events()
            if e["task"] == "verify" and e["state"] == "success"
        ]
        == [initial[0], final[0]],
        "verification incomplete",
    )
    return {
        "airflow": version("apache-airflow"),
        "scheduled": first,
        "stale": stale,
        "backfill": repaired,
        "initial": initial,
        "final": final,
        "events": events(),
    }


def main():
    fixture("seed")
    subprocess.run(["airflow", "db", "migrate"], check=True, timeout=120)
    with ExitStack() as stack:
        services = []

        def launch(*args):
            process = subprocess.Popen(["airflow", *args], start_new_session=True)
            stack.callback(stop, process)
            services.append(process)

        launch("api-server", "--host", "127.0.0.1", "--workers", "1")
        for _ in range(90):
            try:
                with socket.create_connection(("127.0.0.1", 8080), timeout=1):
                    break
            except OSError:
                require(services[0].poll() is None, "API exited")
                time.sleep(1)
        else:
            raise TimeoutError("API failed to bind")
        launch("dag-processor")
        launch("scheduler")
        report = exercise(services)
    (ROOT / "verified.json").write_text(json.dumps(report, indent=2) + "\n")
    print("Airflow checks passed", report["initial"], report["final"])


if __name__ == "__main__":
    try:
        main()
    except Exception:
        for entry in events():
            print("Task evidence", entry)
        logs = Path(os.environ["AIRFLOW_HOME"]) / "logs" / f"dag_id={DAG}"
        for path in sorted(logs.rglob("*.log"))[-10:]:
            print(path, path.read_text(errors="replace")[-3500:])
        raise
