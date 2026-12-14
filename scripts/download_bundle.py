"""Copy the exact four published files out of a Unity Catalog volume."""

import argparse
import re
from pathlib import Path

from marketlake.bridge import COLUMNS, bundle, configuration
from marketlake.manifests import digest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--publication", required=True)
    parser.add_argument("--manifest-sha256", required=True)
    parser.add_argument("--destination", type=Path, required=True)
    parser.add_argument("--execute", action="store_true", required=True)
    args = parser.parse_args()
    cfg = configuration(args.config, live=True)
    if not re.fullmatch("[0-9]+", args.run_id) or not re.fullmatch(
        "[a-f0-9]{32}", args.publication
    ):
        raise ValueError("invalid identifiers")
    from databricks.sdk import WorkspaceClient

    client = WorkspaceClient(profile="marketlake")
    if client.config.host.rstrip("/") != cfg["workspace_host"].rstrip("/"):
        raise ValueError("workspace mismatch")
    prefix = f"{cfg['volume_prefix']}/runs/{args.run_id}/{args.publication}"
    dest = args.destination
    dest.mkdir(parents=True, exist_ok=False)
    for file in ["manifest.json", *(f"{t}.parquet" for t in COLUMNS)]:
        local = dest / file
        client.files.download_to(f"{prefix}/{file}", str(local), overwrite=False)
        if file == "manifest.json" and digest(local.read_bytes()) != args.manifest_sha256:
            raise ValueError("unexpected manifest")
    manifest, _ = bundle(dest, cfg["max_rows"])
    if manifest["publication_id"] != args.publication:
        raise ValueError("publication mismatch")
    print("Verified", args.publication)


if __name__ == "__main__":
    main()
