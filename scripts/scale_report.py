"""Summarize raw scale evidence without accepting a timing as a correctness test."""

import json
import sys
from pathlib import Path
from statistics import median


def summarize(days: dict, runs: list[dict]) -> dict:
    records = days["days"]
    total = sum(r["trades"] + r["quotes"] for r in records)
    if (
        len(records) != 10
        or len({r["publication"] for r in records}) != 10
        or total != 1_000_000
        or any(r["trades"] != 50000 or r["quotes"] != 50000 for r in records)
        or [run["workers"] for run in runs] != [1, 2, 2, 1]
        or len({run["application"] for run in runs}) != 4
        or len({run["gold_sha256"] for run in runs}) != 1
        or any(run["gold_rows"] != 43200 or run["warmup_pairs"] != 1 for run in runs)
    ):
        raise ValueError("incomplete or inconsistent scale evidence")
    summary = {}
    for layout in ("book", "minute"):
        medians = []
        partitions = set()
        for workers in (1, 2):
            times = []
            for run in runs:
                if run["workers"] != workers:
                    continue
                for i in range(5):
                    trial = run["trials"][f"{i}-{layout}"]
                    counts = tuple(trial["partition_rows"])
                    if (
                        len(counts) != 8
                        or sum(counts) != total
                        or min(counts) < 0
                        or len(trial["executors"]) != workers
                        or sum(trial["executors"].values()) != trial["tasks"]
                        or min(trial["executors"].values()) <= 0
                        or trial["layout"] != layout
                        or trial["seconds"] <= 0
                    ):
                        raise ValueError("invalid trial")
                    partitions.add(counts)
                    if i:
                        times.append(trial["seconds"])
            medians.append(median(times))
        if len(partitions) != 1:
            raise ValueError("partition counts changed")
        maximum = max(partitions.pop())
        summary[layout] = dict(
            median_s_1_and_2=medians,
            speedup=medians[0] / medians[1],
            max_rows=maximum,
            max_over_mean=maximum * 8 / total,
        )
    if summary["minute"]["max_rows"] >= summary["book"]["max_rows"]:
        raise ValueError("no skew reduction")
    elapsed = sum(r["publish_s"] for r in records)
    return dict(
        events=total,
        publish_s=elapsed,
        publish_events_s=total / elapsed,
        all_events_s=total / days["seconds_including_generation_replay_and_audit"],
        **summary,
    )


if __name__ == "__main__":
    base = Path(sys.argv[1])
    days = json.loads((base / "days/verified.json").read_bytes())
    runs = [
        json.loads((base / name / "verified.json").read_bytes())
        for name in ("query1", "query2", "repeat2", "repeat1")
    ]
    summary = summarize(days, runs)
    (base / "queries.json").write_text(json.dumps(runs, indent=2) + "\n")
    print(json.dumps(summary, indent=2))
