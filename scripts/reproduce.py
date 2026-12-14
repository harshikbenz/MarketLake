"""Exercise offline gates in fresh namespaces, measuring the child tree on Linux."""

import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path


def resident(pid):
    """Sample live RSS for the experiment and descendants, including JVM and workers."""
    if not Path("/proc/self/statm").is_file():
        return None
    pages = 0
    todo = [pid]
    seen = set()
    while todo:
        proc = todo.pop()
        if proc in seen:
            continue
        seen.add(proc)
        root = Path("/proc") / str(proc)
        try:
            pages += int((root / "statm").read_text().split()[1])
            for thread in (root / "task").iterdir():
                try:
                    todo.extend(map(int, (thread / "children").read_text().split()))
                except FileNotFoundError:
                    continue
        except (FileNotFoundError, ProcessLookupError):
            continue
    return pages * os.sysconf("SC_PAGE_SIZE")


def run(root, smoke_only):
    if not os.environ.get("MARKETLAKE_DELTA_JARS"):
        raise ValueError("set MARKETLAKE_DELTA_JARS to the two cached JVM artifacts")
    root.mkdir(parents=True, exist_ok=False)
    experiment = root / "experiment"
    baseline = json.loads(Path("docs/results/phase-4-benchmark.json").read_bytes())
    receipt = {"steps": {}, "verified": False}

    def save():
        (root / "verification.json").write_text(json.dumps(receipt, indent=2) + "\n")

    def step(label, cmd):
        start = time.monotonic()
        peak = None
        with subprocess.Popen(cmd) as process:
            while process.poll() is None:
                if label == "measure":
                    value = resident(process.pid)
                    if value is not None:
                        peak = max(peak or 0, value)
                time.sleep(0.25)
        receipt["steps"][label] = {
            "exit": process.returncode,
            "seconds": round(time.monotonic() - start, 3),
        }
        if label == "measure":
            receipt["sampled_tree_rss_bytes"] = peak
            receipt["sample_period_s"] = 0.25
        save()
        if process.returncode:
            raise subprocess.CalledProcessError(process.returncode, cmd)

    if not smoke_only:
        for test in (
            "check",
            "runtime",
            "integration",
            "gold-test",
            "bridge-test",
            "research-test",
        ):
            step(test, ["make", test, "PYTHON=" + sys.executable])
    step(
        "measure",
        [sys.executable, "scripts/measure.py", str(experiment)]
        + (["--smoke-only"] if smoke_only else []),
    )
    data = json.loads((experiment / "report.json").read_bytes())
    sections = ["smoke"]
    if not smoke_only:
        step("layout", [sys.executable, "scripts/layout.py", str(experiment)])
        sections.append("paired")
    for section in sections:
        if data[section]["logical"] != baseline[section]["logical"]:
            raise ValueError("logical hash drift in " + section)
    receipt.update(
        verified=True,
        matched_sections=sections,
        smoke_seconds=data["smoke"]["setup_to_approval_s"],
        publication=data["smoke"]["manifest"]["publication_id"],
    )
    save()
    print("Reproduction receipt", json.dumps(receipt))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("root", type=Path)
    parser.add_argument("--smoke-only", action="store_true")
    args = parser.parse_args()
    run(args.root, args.smoke_only)
