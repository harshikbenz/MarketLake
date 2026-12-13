"""Replay the hand-checked corrections from a source checkout."""

import json
from pathlib import Path

from .reference import resolve, totals

FIXTURES = Path(__file__).resolve().parents[2] / "fixtures"


def main() -> None:
    rows = [json.loads(line) for line in (FIXTURES / "events.jsonl").read_text().splitlines()]
    for expected in json.loads((FIXTURES / "expected.json").read_text()):
        cutoff = expected.pop("cutoff_ns")
        actual = totals(resolve(rows, cutoff))
        if actual != expected:
            raise SystemExit(f"at {cutoff} expected {expected}, got {actual}")
        print(cutoff, actual)


if __name__ == "__main__":
    main()
