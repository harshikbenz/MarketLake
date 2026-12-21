"""Short-lived single-host Spark standalone processes and publication task evidence."""

import json
import os
import re
import signal
import subprocess
import time
from collections import Counter, defaultdict
from collections.abc import Callable, Iterator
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
def cluster(
    home: Path,
    base: Path,
    workers: int,
    *,
    drill: Callable[[Callable[[], None]], None] | None = None,
) -> Iterator[str]:
    if workers not in (1, 2):
        raise ValueError("expected one or two workers")
    if drill is not None and workers != 2:
        raise ValueError("loss drill requires two workers")
    base.mkdir(parents=True, exist_ok=False)
    processes: list[subprocess.Popen[bytes]] = []

    lost: subprocess.Popen[bytes] | None = None
    armed = False

    def lose_worker() -> None:
        nonlocal lost
        if not armed or lost is not None:
            raise RuntimeError("worker loss is disarmed")
        victim = pending[0][0]
        if victim.poll() is not None:
            raise RuntimeError("worker already exited")
        # This session was created by launch(). Never accept a PID from the caller.
        os.killpg(victim.pid, signal.SIGKILL)
        if victim.wait(timeout=10) != -signal.SIGKILL:
            raise RuntimeError("worker did not exit as expected")
        lost = victim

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
        if drill is not None:
            armed = True
            drill(lose_worker)
        yield master
        if drill is not None and lost is None:
            raise RuntimeError("worker loss never triggered")
        if any(proc.poll() is not None for proc in processes if proc is not lost):
            raise RuntimeError("standalone service exited unexpectedly")
    finally:
        armed = False
        for process in reversed(processes):
            if process is not lost:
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


def recovery_tasks(log: Path, partitions: int) -> dict[str, int | str]:
    """Prove the same interrupted partition finished on the surviving executor."""
    stages: dict[int, str] = {}
    removed = set()
    registered = set()
    failed = []
    done: dict[tuple[str, int], tuple[str, int, int]] = {}
    finished = False
    with log.open() as stream:
        for line in stream:
            event = json.loads(line)
            kind = event["Event"]
            if kind == "SparkListenerExecutorAdded":
                registered.add(event["Executor ID"])
            elif kind == "SparkListenerExecutorRemoved":
                removed.add(event["Executor ID"])
            elif kind == "SparkListenerJobStart":
                group = (event.get("Properties") or {}).get("spark.jobGroup.id")
                if group in ("loss", "replay"):
                    stages.update({stage: group for stage in event["Stage IDs"]})
            elif kind == "SparkListenerTaskEnd" and event["Stage ID"] in stages:
                stage = event["Stage ID"]
                info = event["Task Info"]
                reason = event["Task End Reason"]["Reason"]
                key = stages[stage], info["Index"]
                attempt = info["Executor ID"], info["Attempt"], stage
                if reason == "Success" and key not in done:
                    done[key] = attempt
                elif reason == "ExecutorLostFailure" and key[0] == "loss":
                    failed.append((key, attempt))
                else:
                    raise ValueError(f"unexpected task outcome {key} {reason}")
            elif kind == "SparkListenerApplicationEnd":
                finished = True
    expected = {(group, i) for group in ("loss", "replay") for i in range(partitions)}
    if not finished or set(done) != expected or len(failed) != 1 or len(registered) != 2:
        raise ValueError("incomplete worker loss evidence")
    key, (victim, attempt_id, stage) = failed[0]
    survivor, retry_id, retry_stage = done[key]
    if (
        removed != {victim}
        or registered - removed != {survivor}
        or stage != retry_stage
        or retry_id <= attempt_id
        or any(value[0] != survivor for value in done.values())
    ):
        raise ValueError("missing retry on surviving executor")
    return dict(
        removed_executor=victim,
        surviving_executor=survivor,
        stage=stage,
        partition=key[1],
        failed_attempt=attempt_id,
        successful_attempt=retry_id,
        recovered_partitions=partitions,
        replay_partitions=partitions,
    )
