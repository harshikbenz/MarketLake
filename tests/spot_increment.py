"""Compare a cached full build with a date-by-date replay of the same five archives."""

import json
import shutil
import sys
from argparse import Namespace
from datetime import date
from pathlib import Path

from spot import execute


def run(base: Path) -> None:
    root = base / "increment"
    full = base / "full"
    for folder in (root, full):
        shutil.copytree(base / "cache", folder / "cache")
    symbols = ["BTCUSDT", "ETHUSDT", "SOLUSDT"]
    args = Namespace(root=full, study=True, daily=False, fetch=False, postgres=False)
    build = execute(args, date(2025, 1, 4))
    args = Namespace(root=root, study=False, daily=True, fetch=False, postgres=False, symbols=symbols)
    seed = execute(args, date(2025, 1, 3))
    args.symbols = symbols[1:]
    new = execute(args, date(2025, 1, 4))
    repeat = execute(args, date(2025, 1, 4))
    args.study, args.daily = True, False
    final = execute(args, date(2025, 1, 4))
    assert [r["new"] for r in (build, seed, new, repeat, final)] == [5, 3, 2, 0, 0]
    assert (seed["trades"], new["trades"]) == (3563799, 3988430)
    assert repeat["partitions"] == [] and not final["tasks"]
    assert (build["trades"], build["matched"]) == (7552229, 7200)
    for a, b, c in zip(
        build["partitions"], seed["partitions"] + new["partitions"], final["partitions"], strict=True
    ):
        for key in ("symbol", "day", "publication", "trades", "bars_sha256", "matched"):
            assert a[key] == b[key] == c[key], key
    receipt = dict(build=build, seed=seed, increment=new, repeat=repeat, final=final)
    (base / "increment.json").write_text(json.dumps(receipt, indent=2) + "\n")
    for name, value in receipt.items():
        print("SPOT_COMPARE", name, json.dumps(value, separators=(",", ":")))


if __name__ == "__main__":
    run(Path(sys.argv[1]))
