"""Inspect a plan, verify a downloaded candidate or explicitly run a bounded Snowflake load."""

import argparse
import json
import re
from pathlib import Path

from marketlake.bridge import COLUMNS, PROJECT, bundle, configuration, declarations, reconcile
from marketlake.manifests import canonical, digest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=PROJECT / "configs/cloud.json")
    parser.add_argument("--bundle", type=Path)
    parser.add_argument("--manifest-sha256")
    parser.add_argument("--fail-at", choices=("after_load", "after_switch"))
    parser.add_argument("--cleanup-stage", action="store_true")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--dry-run", action="store_true")
    mode.add_argument("--execute", action="store_true")
    args = parser.parse_args()
    cfg = configuration(args.config, live=args.execute)
    plan = {
        "namespace": cfg["namespace"],
        "volume_prefix": cfg["volume_prefix"],
        "max_rows": cfg["max_rows"],
        "timeout_seconds": cfg["timeout_seconds"],
        "schemas": {k: declarations(k) for k in COLUMNS},
        "mode": "offline" if args.dry_run else "warehouse",
    }
    if args.bundle:
        actual = digest((args.bundle / "manifest.json").read_bytes())
        if (args.execute or args.manifest_sha256) and args.manifest_sha256 != actual:
            raise ValueError("expected trusted manifest hash from the Databricks job")
        manifest, rows = bundle(args.bundle, cfg["max_rows"])
        plan["publication_id"] = manifest["publication_id"]
        if args.execute and manifest["config_hash"] != digest(canonical(cfg)):
            raise ValueError("configuration differs from the Databricks job")
        if args.dry_run:
            import pyarrow.parquet as pq

            alternate = {
                k: [
                    tuple(r[c] for c in cols)
                    for r in pq.read_table(args.bundle / f"{k}.parquet").to_pylist()
                ]
                for k, cols in COLUMNS.items()
            }
            plan["arrow_vs_duckdb"] = reconcile(rows, alternate, manifest["publication_id"])
    if args.cleanup_stage:
        if not args.bundle:
            parser.error("cleanup requires a verified publication")
        pid = manifest["publication_id"]
        plan["cleanup"] = [f"@{cfg['namespace']}_STAGE.ML_FILES/{pid}/{k}.parquet" for k in COLUMNS]
    if args.dry_run:
        print(json.dumps(plan, indent=2))
        return
    if not args.bundle:
        parser.error("live execution requires a verified bundle")
    if not all(re.fullmatch("[a-zA-Z_][a-zA-Z0-9_]*", cfg[k]) for k in ("database", "warehouse")):
        raise ValueError("simple database and warehouse names required")
    import snowflake.connector

    from marketlake.warehouse import load

    with snowflake.connector.connect(
        connection_name="marketlake",
        account=cfg["snowflake_account"],
        warehouse=cfg["warehouse"],
        database=cfg["database"],
        autocommit=True,
        network_timeout=cfg["timeout_seconds"],
    ) as connection:
        if args.cleanup_stage:
            with connection.cursor() as cursor:
                for stage_path in plan["cleanup"]:
                    cursor.execute(f"REMOVE {stage_path} PATTERN='.*[.]parquet$'")
                    print(cursor.sfqid, cursor.fetchall())
            return
        print(
            json.dumps(
                load(connection, args.bundle, cfg, args.fail_at, trusted_sha=args.manifest_sha256),
                indent=2,
            )
        )


if __name__ == "__main__":
    main()
