"""Check the connections between independently executed V1 exercises."""

import argparse
import json
from pathlib import Path
from typing import Any

from marketlake.manifests import canonical, digest

Record = dict[str, Any]
RESULTS = Path("docs/results")


def read(path: Path) -> Record:
    data = json.loads(path.read_bytes())
    if not isinstance(data, dict):
        raise ValueError(f"expected an object in {path}")
    return data


def require(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(message)


def package_hash() -> str:
    files = Path("src/marketlake").glob("*.py")
    return digest(canonical({p.name: digest(p.read_bytes()) for p in files}))


def engine(cluster: Record, demo: Record, pg: Record, loss: Record) -> Record:
    """An approved fixture, the independent reader and the database must agree."""
    baseline = read(RESULTS / "phase-6-two.json")
    for field in ("publication_id", "logical", "independent_audit", "input_rows", "submissions"):
        require(cluster[field] == baseline[field], f"standalone drift in {field}")
    require(cluster["package_sha256"] == package_hash(), "standalone used different source")
    tasks = cluster["executors"]
    require(
        cluster["workers"] == len(tasks) == 2 and all(t["tasks"] > 0 for t in tasks.values()),
        "missing executor work",
    )
    pid = cluster["publication_id"]
    sql = read(RESULTS / "phase-7-postgres.json")
    require(pg["index_study"]["publication"] == pid, "SQL publication differs")
    require(pg["reconciled"] == sql["reconciled"], "warehouse values differ")
    rows = {t: v["rows"] for t, v in pg["reconciled"].items()}
    require(rows == cluster["independent_audit"]["verified_rows"], "warehouse coverage differs")
    require(pg["checked_feature_rows"] == 2880, "incomplete feature window check")
    require(pg["temporary_database_removed"] is True, "temporary database remains")

    reference = read(RESULTS / "phase-5-recovery.json")
    require(demo["steps"] == reference["steps"], "recovery history differs")
    require(demo["failed_attempt"] != demo["successful_retry"], "missing separate retry")
    # SQL observes initial, aborted correction, correction, committed withdrawal and retry.
    # The lake exercise instead fails while exporting the withdrawal.
    prices = [demo["steps"][i]["vwap"] for i in (0, 0, 2, 4, 4)]
    require(pg["reader_vwap"] == prices and pg["versions"] == 3, "reader history differs")
    require(
        loss["events"] == 1_000_000
        and loss["lots"] == 3_000_000
        and loss["notional_cents"] == 314_999_965
        and loss["removed_executor"] != loss["surviving_executor"]
        and loss["successful_attempt"] > loss["failed_attempt"]
        and loss["recovered_partitions"] == loss["replay_partitions"] == 8,
        "worker recovery incomplete",
    )
    return dict(
        publication=pid,
        warehouse_rows=sum(rows.values()),
        feature_rows=pg["checked_feature_rows"],
        prices=prices,
        recovered_partitions=loss["recovered_partitions"],
        database_removed=True,
    )


def trace(record: Record) -> list[tuple[Any, ...]]:
    result = []
    for event in record["events"]:
        payload = dict(event.get("result", {}))
        # Scheduling delays and attempt clocks vary across machines.
        if event["task"] == "verify" and event["state"] == "success":
            require(payload.pop("publication_age_ns") >= 0, "invalid publication age")
        result.append(
            (
                event["day"],
                event["task"],
                event["state"],
                event.get("reason"),
                payload,
            )
        )
    return result


def schedule(record: Record) -> Record:
    """Reject a skipped drill, changed output or missing cleanup."""
    reference = read(RESULTS / "phase-8-airflow.json")
    require(record["cleaned"] is True, "Compose cleanup incomplete")
    for field in ("initial", "final"):
        require(record[field] == reference[field], f"changed {field} schedule output")
    for field in ("scheduled", "stale", "backfill"):
        require(record[field][:2] == reference[field][:2], f"unexpected {field} outcome")
    require(trace(record) == trace(reference), "task history differs")
    return dict(initial=record["initial"], final=record["final"], cleaned=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("suite", choices=("engine", "schedule"))
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    root = args.directory
    if args.suite == "engine":
        result = engine(
            read(root / "standalone/verified.json"),
            read(root / "recovery/receipt.json"),
            read(root / "postgres/verified.json"),
            read(root / "loss/verified.json"),
        )
    else:
        result = schedule(read(root / "airflow/verified.json"))
    print("V1_VERIFIED", args.suite, json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
