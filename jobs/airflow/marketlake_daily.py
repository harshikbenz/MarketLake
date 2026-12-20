"""One daily UTC interval at a time. Only short, pinned IDs travel through XCom."""

import os
import subprocess
from datetime import timedelta

import pendulum
from airflow.sdk import DAG, get_current_context, task
from airflow.timetables.interval import CronDataIntervalTimetable

with DAG(
    dag_id="marketlake_daily",
    start_date=pendulum.parse(os.environ["ML_FIRST_DAY"], tz="UTC"),
    end_date=pendulum.parse(os.environ["ML_LAST_DAY"], tz="UTC").end_of("day"),
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
    catchup=True,
    max_active_runs=1,
    is_paused_upon_creation=False,
    default_args={"execution_timeout": timedelta(minutes=8)},
) as dag:

    @task(retries=1, retry_delay=timedelta(seconds=5))
    def step(name, token=None):
        ctx = get_current_context()
        day = ctx["data_interval_start"].date().isoformat()
        command = [
            "/opt/engine/bin/python",
            "scripts/daily_task.py",
            name,
            day,
            str(ctx["ti"].try_number),
        ]
        if token is not None:
            command.append(token)
        env = {k: os.environ[k] for k in ("HOME", "PATH", "ML_ROOT", "MARKETLAKE_DELTA_JARS")}
        if name in ("serve", "verify"):
            env["ML_DB_PASSWORD"] = os.environ["ML_DB_PASSWORD"]
            env["ML_DRILL"] = os.environ.get("ML_DRILL", "")
        env["PYTHONPATH"] = "/project/src"
        env["PATH"] = "/opt/engine/bin:" + env["PATH"]
        result = subprocess.run(
            command, check=True, cwd="/project", env=env, stdout=subprocess.PIPE, text=True
        )
        return result.stdout.strip().splitlines()[-1]

    batch = step.override(task_id="validate", retries=0)("validate")
    publication = step.override(task_id="publish")("publish", batch)
    served = step.override(task_id="serve")("serve", publication)
    step.override(task_id="verify")("verify", served)
