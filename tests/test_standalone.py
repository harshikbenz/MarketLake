"""The cluster gate must reject registration without successful publication work."""

import io
import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import Mock, patch

from marketlake.cli import main
from marketlake.standalone import cluster, publication_tasks


def task(executor, stage=4, reason="Success"):
    return {
        "Event": "SparkListenerTaskEnd",
        "Stage ID": stage,
        "Task End Reason": {"Reason": reason},
        "Task Info": {"Executor ID": executor},
        "Task Metrics": {
            "Input Metrics": {"Bytes Read": 1024},
            "Shuffle Write Metrics": {"Shuffle Bytes Written": 16},
        },
    }


class Standalone(unittest.TestCase):
    def evidence(self, *tasks, terminal=True):
        records = [
            {"Event": "SparkListenerExecutorAdded", "Executor ID": "0"},
            {"Event": "SparkListenerExecutorAdded", "Executor ID": "1"},
            {
                "Event": "SparkListenerJobStart",
                "Properties": {"spark.jobGroup.id": "smoke"},
                "Stage IDs": [4],
            },
            *tasks,
        ]
        if terminal:
            records.append({"Event": "SparkListenerApplicationEnd"})
        with TemporaryDirectory() as tmp:
            log = Path(tmp) / "example"
            log.write_text("".join(json.dumps(event) + "\n" for event in records))
            return publication_tasks(log, 2)

    def test_cli_rejects_ambiguous_launch(self):
        for args in (
            "publish --workers 2",
            "publish --backend standalone",
            "run --backend standalone --cluster-dir z --workers 3",
            "snapshot --backend standalone --cluster-dir z --publication current",
        ):
            with (
                self.subTest(args=args),
                patch("sys.argv", ["marketlake", *args.split()]),
                patch("sys.stderr", io.StringIO()),
                self.assertRaises(SystemExit) as failure,
            ):
                main()
            self.assertEqual(failure.exception.code, 2)

    def test_two_executors(self):
        result = self.evidence(task("0"), task("1"), task("0"), task("1", 99))
        self.assertEqual(
            result["0"], {"tasks": 2, "input_bytes": 2048, "shuffle_written_bytes": 32}
        )
        self.assertEqual(result["1"]["tasks"], 1)

    def test_idle_failed_or_unrelated_executors_do_not_count(self):
        for other in (
            task("0"),
            task("1", 5),
            task("1", reason="ExceptionFailure"),
            task("driver"),
            task("unregistered"),
        ):
            with self.subTest(other=other), self.assertRaisesRegex(ValueError, "executor evidence"):
                self.evidence(task("0"), other)

    def test_unfinished_history(self):
        with self.assertRaisesRegex(ValueError, "executor evidence"):
            self.evidence(task("0"), task("1"), terminal=False)

    def test_invalid_or_reused_namespace(self):
        with TemporaryDirectory() as tmp:
            home = Path(tmp)
            with self.assertRaises(ValueError), cluster(home, home, 3):
                self.fail("started an unsupported cluster")
            with self.assertRaises(FileExistsError), cluster(home, home, 1):
                self.fail("reused a directory")

    def test_partial_startup_stops_owned_services(self):
        with TemporaryDirectory() as tmp:
            home = Path(tmp)
            master, worker = Mock(), Mock()
            with (
                patch("marketlake.standalone.subprocess.Popen", side_effect=[master, worker]),
                patch(
                    "marketlake.standalone._wait",
                    side_effect=["spark://127.0.0.1:7077", RuntimeError("worker failed")],
                ),
                patch("marketlake.standalone._stop") as stop,
                self.assertRaisesRegex(RuntimeError, "worker failed"),
                cluster(home, home / "services", 1),
            ):
                self.fail("started after failure")
            self.assertEqual([call.args[0] for call in stop.call_args_list], [worker, master])
