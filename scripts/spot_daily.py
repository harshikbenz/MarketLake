"""Foreground scheduler. Start immediately, then at 02:00 UTC. Stop with Ctrl-C."""

import subprocess
import sys
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path


def next_run(now: datetime) -> datetime:
    target = now.astimezone(UTC).replace(hour=2, minute=0, second=0, microsecond=0)
    return target if target > now else target + timedelta(days=1)


def main() -> None:
    command = [sys.executable, str(Path(__file__).with_name("spot.py")), "--daily", *sys.argv[1:]]
    while True:
        result = subprocess.run(command)
        if result.returncode == 2 or "--help" in command or "-h" in command:
            raise SystemExit(result.returncode)
        target = next_run(datetime.now(UTC))
        print(f"Exit {result.returncode}. Next attempt {target.isoformat()}", flush=True)
        while (remaining := (target - datetime.now(UTC)).total_seconds()) > 0:
            time.sleep(min(remaining, 60))


if __name__ == "__main__":
    main()
