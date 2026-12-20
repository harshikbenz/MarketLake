"""Short-lived single-host Spark standalone processes and publication task evidence."""

import json
import os
import re
import signal
import subprocess
import time
from collections import Counter, defaultdict
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

HOST = "127.0.0.1"


def _wait(process: subprocess.Popen[bytes], log: Path, pattern: str) -> str:
    deadline = time.monotonic() + 45
    while time.monotonic() < deadline:
        if process.poll() is not None:
            break
        match = re.search(pattern, log.read_text(errors="replace"))
        if match:
            return match[0]
        time.sleep(0.2)
    raise RuntimeError(f"Spark service failed to start. Inspect {log}")


def _stop(process: subprocess.Popen[bytes]) -> None:
    # Each service owns a new session, including any executor it launched.
    try:
        os.killpg(process.pid, signal.SIGTERM)
    except ProcessLookupError:
        pass
    try:
        process.wait(timeout=10)
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)
        process.wait()


@contextmanager
def cluster(home: Path, base: Path, workers: int) -> Iterator[str]:
    if workers not in (1, 2):
        raise ValueError("expected one or two workers")
    base.mkdir(parents=True, exist_ok=False)
    processes: list[subprocess.Popen[bytes]] = []

    def launch(role: str, name: str, *args: str) -> tuple[subprocess.Popen[bytes], Path]:
        log = base / f"{name}.log"
        env = dict(
            os.environ,
            SPARK_HOME=str(home),
            SPARK_LOCAL_IP=HOST,
            SPARK_DAEMON_MEMORY="384m",
            SPARK_MASTER_OPTS="-Dspark.master.rest.enabled=false",
        )
        command = [
            str(home / "bin/spark-class"),
            f"org.apache.spark.deploy.{role.lower()}.{role}",
            "--host",
            HOST,
            "--port",
            "0",
            "--webui-port",
            "0",
            *args,
        ]
        with log.open("xb") as out:
            process = subprocess.Popen(
                command, env=env, stdout=out, stderr=subprocess.STDOUT, start_new_session=True
            )
        processes.append(process)
        return process, log

    try:
        master = _wait(*launch("Master", "master"), r"spark://127\.0\.0\.1:\d+")
        pending = [
            launch(
                "Worker",
                f"worker-{i}",
                "--cores",
                "1",
                "--memory",
                "1024m",
                "--work-dir",
                str(base / f"scratch-{i}"),
                master,
            )
            for i in range(workers)
        ]
        for process, log in pending:
            _wait(process, log, "Successfully registered with master")
        yield master
        if any(proc.poll() is not None for proc in processes):
            raise RuntimeError("standalone service exited unexpectedly")
    finally:
        for process in reversed(processes):
            _stop(process)


def publication_tasks(log: Path, workers: int) -> dict[str, dict[str, int]]:
    """Require successful tasks on distinct executors during the actual publication."""
    registered: set[str] = set()
    stages: set[int] = set()
    counts: dict[str, Counter[str]] = defaultdict(Counter)
    finished = False
    with log.open() as stream:
        for line in stream:
            event = json.loads(line)
            kind = event["Event"]
            if kind == "SparkListenerExecutorAdded":
                registered.add(event["Executor ID"])
            elif kind == "SparkListenerJobStart":
                if (event.get("Properties") or {}).get("spark.jobGroup.id") == "smoke":
                    stages.update(event["Stage IDs"])
            elif kind == "SparkListenerTaskEnd" and event["Stage ID"] in stages:
                if event["Task End Reason"]["Reason"] != "Success":
                    continue
                executor = event["Task Info"]["Executor ID"]
                metrics = event["Task Metrics"]
                counts[executor]["tasks"] += 1
                counts[executor]["input_bytes"] += metrics["Input Metrics"]["Bytes Read"]
                counts[executor]["shuffle_written_bytes"] += metrics["Shuffle Write Metrics"][
                    "Shuffle Bytes Written"
                ]
            elif kind == "SparkListenerApplicationEnd":
                finished = True
    if not finished or "driver" in counts or set(counts) != registered or len(counts) != workers:
        raise ValueError("incomplete executor evidence for publication")
    return {key: dict(value) for key, value in sorted(counts.items())}
