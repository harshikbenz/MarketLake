"""Own a fresh Compose project. Never reuse a database or clean up another project."""

import json
import os
import secrets
import subprocess
import sys
from pathlib import Path


def run(base):
    if os.environ.get("DOCKER_HOST") or os.environ.get("DOCKER_CONTEXT"):
        raise ValueError("this exercise uses a local Docker context only")
    endpoint = subprocess.check_output(
        ["docker", "context", "inspect", "--format", "{{.Endpoints.docker.Host}}"], text=True
    ).strip()
    if not endpoint.startswith("unix://"):
        raise ValueError("expected a local Unix Docker socket")
    base.mkdir(parents=True, exist_ok=False)
    project = "marketlake-" + secrets.token_hex(8)
    command = ["docker", "compose", "--project-name", project, "--file", "compose.yaml"]
    keys = ("ML_ADMIN_PASSWORD", "ML_META_PASSWORD", "ML_DB_PASSWORD", "ML_JWT")
    credentials = {k: secrets.token_hex(32) for k in keys}
    env = dict(os.environ, **credentials)
    if os.environ.get("GITHUB_ACTIONS") == "true":
        for value in credentials.values():
            print("::add-mask::" + value, flush=True)
    print("Starting isolated Compose project", project, flush=True)
    subprocess.run([*command, "config", "--quiet"], env=env, check=True)
    try:
        subprocess.run(
            [
                *command,
                "up",
                "--build",
                "--exit-code-from",
                "pipeline",
                "--abort-on-container-exit",
            ],
            env=env,
            check=True,
            timeout=1450,
        )
        path = base / "pipeline.json"
        subprocess.run(
            [*command, "cp", "pipeline:/project/work/verified.json", str(path)], env=env, check=True
        )
        receipt = json.loads(path.read_bytes())
    finally:
        subprocess.run(
            [*command, "down", "--volumes", "--remove-orphans", "--rmi", "local"],
            env=env,
            check=True,
            timeout=90,
        )
    label = "label=com.docker.compose.project=" + project
    for resource in ("container", "network", "volume"):
        flags = ["--all"] if resource == "container" else []
        if subprocess.check_output(
            ["docker", resource, "ls", *flags, "-q", "--filter", label]
        ).strip():
            raise RuntimeError("residual project " + resource)
    receipt["cleaned"] = True
    output = json.dumps(receipt, indent=2) + "\n"
    (base / "verified.json").write_text(output)
    print("MARKETLAKE_VERIFIED " + json.dumps(receipt, separators=(",", ":")))


if __name__ == "__main__":
    run(Path(sys.argv[1]))
