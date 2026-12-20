"""Start a disposable socket-only PostgreSQL server and test two real Spark outputs."""

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory


def run(base, smoke, demo):
    base.mkdir(parents=True, exist_ok=False)
    bindir = os.environ.get("PG_BINDIR")
    if not bindir:
        bindir = subprocess.check_output(["pg_config", "--bindir"], text=True).strip()
    binaries = Path(bindir)
    env = {k: v for k, v in os.environ.items() if not k.startswith("PG")}
    # pg_ctl needs to access its own postgres binary. Keep the socket path short.
    with TemporaryDirectory(prefix="ml-pg-", dir="/tmp") as tmp:
        home = Path(tmp)
        data = home / "data"
        subprocess.run(
            [
                str(binaries / "initdb"),
                "-D",
                str(data),
                "-U",
                "marketlake",
                "--no-locale",
                "--encoding=UTF8",
                "--auth-local=trust",
                "--auth-host=reject",
            ],
            env=env,
            check=True,
        )
        ctl = [str(binaries / "pg_ctl"), "-D", str(data), "-w", "-t", "45"]
        log = base / "postgres.log"
        try:
            subprocess.run(
                [
                    *ctl,
                    "-l",
                    str(log.resolve()),
                    "-o",
                    f"-c listen_addresses='' -c unix_socket_directories={tmp}",
                    "start",
                ],
                env=env,
                check=True,
            )
            result = base / "checks.json"
            subprocess.run(
                [sys.executable, "tests/postgres_engine.py", str(smoke), str(demo), str(result)],
                check=True,
                timeout=180,
                env=dict(env, PGHOST=tmp, PGDATABASE="postgres", PGUSER="marketlake"),
            )
        finally:
            if (data / "postmaster.pid").exists():
                subprocess.run([*ctl, "-m", "fast", "stop"], env=env, check=True)
    checks = json.loads(result.read_bytes())
    checks["temporary_database_removed"] = not home.exists()
    if not checks["temporary_database_removed"]:
        raise RuntimeError("database cleanup failed")
    report = json.dumps(checks, indent=2) + "\n"
    (base / "verified.json").write_text(report)
    print(report)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("base", type=Path)
    p.add_argument("smoke", type=Path)
    p.add_argument("demo", type=Path)
    args = p.parse_args()
    run(args.base, args.smoke, args.demo)
