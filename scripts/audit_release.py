"""Cross-check a local reproduction, recovery demo and cached public replay. No network."""

import argparse
import json
from pathlib import Path

from marketlake.bridge import compare_readers
from marketlake.manifests import canonical, decode, digest
from marketlake.snapshots import control, read_snapshot


def require(condition, message):
    if not condition:
        raise ValueError(message)


def audit(reproduction, demo, public):
    experiment = reproduction / "experiment"
    receipt = decode((reproduction / "verification.json").read_bytes())
    stages = {
        "check",
        "runtime",
        "integration",
        "gold-test",
        "bridge-test",
        "research-test",
        "measure",
        "layout",
    }
    require(
        receipt["verified"] is True
        and set(receipt["steps"]) == stages
        and all(s["exit"] == 0 for s in receipt["steps"].values()),
        "incomplete offline gates",
    )
    benchmark = decode((experiment / "report.json").read_bytes())
    baseline = decode(Path("docs/results/phase-4-benchmark.json").read_bytes())
    for section in ("smoke", "paired"):
        require(
            benchmark[section]["logical"] == baseline[section]["logical"],
            "unexpected logical values",
        )
    for path, expected in benchmark["source_hashes"].items():
        require(digest(Path(path).read_bytes()) == expected, f"changed measurement input: {path}")
    package = digest(
        canonical({p.name: digest(p.read_bytes()) for p in Path("src/marketlake").glob("*.py")})
    )
    smoke = benchmark["smoke"]
    meta = read_snapshot(experiment / "smoke", "current")
    require(
        meta == smoke["manifest"] and meta["publication_id"] == receipt["publication"],
        "smoke identity",
    )
    require(meta["code_hash"] == package, "package changed after reproduction")
    require(
        digest((experiment / "panel.parquet").read_bytes()) == smoke["panel"]["sha256"],
        "altered panel",
    )
    trials = benchmark["paired"]["samples"]
    require(
        {t["trial"] for t in trials}
        == {f"{m}-{i}" for m in ("full", "incremental") for i in range(3)}
        and len(trials) == 6
        and len({r["publication_id"] for r in trials}) == 1,
        "trial identity",
    )
    for trial in trials:
        manifest = read_snapshot(experiment / trial["trial"], "current")
        require(
            manifest["publication_id"] == trial["publication_id"]
            and manifest["code_hash"] == package,
            "trial mismatch",
        )
    layout = decode((experiment / "layout/layout.json").read_bytes())
    require(
        layout["publication"] == meta["publication_id"]
        and layout["result_sha256"]
        == decode(Path("docs/results/phase-4-layout.json").read_bytes())["result_sha256"],
        "layout results",
    )
    example = decode((demo / "receipt.json").read_bytes())
    lake = demo / "lake"
    state = control(lake)
    steps = example["steps"]
    require(
        len(steps) == 8 and len(state["approved"]) == 3 and state["switches"] == example["actions"],
        "recovery evidence",
    )
    expected = json.loads(Path("fixtures/expected.json").read_bytes())
    ids = [steps[i]["publication_id"] for i in (0, 2, 4)]
    require(
        len(set(ids)) == 3 and set(ids) == set(state["approved"]), "unexpected approval history"
    )
    for step, index in zip(steps, (0, 0, 1, 1, 2, 0, 0, 2), strict=True):
        require(
            step["publication_id"] == ids[index]
            and all(step[k] == expected[index][k] for k in ("volume", "notional", "vwap")),
            "incorrect reader result",
        )
    for pid in ids:
        require(read_snapshot(lake, pid)["code_hash"] == package, "demo code changed")
    require(
        state["active"] == ids[-1]
        and state["tip"] == ids[-1]
        and not state["running"]
        and not state["pending"],
        "incomplete recovery",
    )
    require(
        state["approved"][ids[-1]]
        == example["manifest_sha256"]
        == digest((demo / "bundle/manifest.json").read_bytes()),
        "untrusted export",
    )
    require(compare_readers(demo / "bundle") == example["verified_tables"], "bundle comparison")
    real = decode(public.read_bytes())
    require(
        real == decode(Path("docs/results/phase-4-public.json").read_bytes())
        and real["sha256"] == decode(Path("configs/binance.json").read_bytes()),
        "public replay changed",
    )
    return dict(
        scope="local",
        package_sha256=package,
        offline=receipt,
        smoke=smoke["independent_audit"],
        input_rows=smoke["quality"]["physical"],
        driver_peak_rss_bytes=smoke["python_peak_rss_bytes"],
        panel_rows=smoke["panel"]["rows"],
        panel_sha256=smoke["panel"]["sha256"],
        trial_ids=[r["publication_id"] for r in trials],
        demo_approvals=ids,
        public_trades=sum(day["trades"] for day in real["days"].values()),
        cloud_pending=["LH-A6 after load and after switch", "LH-A7", "LH-A9"],
    )


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    for name in ("reproduction", "demo", "public"):
        p.add_argument(name, type=Path)
    args = p.parse_args()
    print(json.dumps(audit(args.reproduction, args.demo, args.public), indent=2))
