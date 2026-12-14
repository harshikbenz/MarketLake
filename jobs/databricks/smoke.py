"""Bounded Databricks Python job. Supply a workspace checkout and a dedicated volume."""

import argparse
import json
import re
import sys
import time
from pathlib import Path


def execute(spark, project, cfg, run_id, parent, manifest_files):
    from marketlake.bridge import bundle
    from marketlake.dimensions import CATALOG, catalog, with_symbols
    from marketlake.gold import TABLES, aggregate
    from marketlake.identity import publication_id, transform_signature
    from marketlake.lake import current, process_batch
    from marketlake.manifests import canonical, digest, validate_manifest
    from marketlake.pipeline import _versions
    from marketlake.snapshots import export_table, validate_daily, write_gold

    if not re.fullmatch("[0-9]+", run_id) or (parent and not re.fullmatch("[0-9a-f]{32}", parent)):
        raise ValueError("expected numeric job run and optional publication parent")
    cap = cfg["max_rows"]
    base = Path(cfg["volume_prefix"])
    batch_ids = []
    size = 0
    sources = []
    for name in manifest_files:
        if not re.fullmatch("[a-zA-Z0-9_-]+", name):
            raise ValueError("expected a simple input directory name")
        source = base / "input" / name / "manifest.json"
        batch = validate_manifest(source)
        batch_ids.append(batch.batch_id)
        size += sum(item.rows for item in batch.files)
        sources.append(source)
    if not sources or size > cap or len(set(batch_ids)) != len(batch_ids):
        raise ValueError("expected unique, bounded source manifests")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.ansi.enabled", "true")
    directory = base / "runs" / run_id
    directory.mkdir(parents=True, exist_ok=False)
    lake = directory / "tables"
    for source in sources:
        receipt = process_batch(spark, source, lake)
        if receipt["blocked"] or receipt["backfill"]:
            raise ValueError("quality hold or old correction requires manual investigation")
    instruments = catalog(spark, lake, CATALOG.read_bytes())
    frame = with_symbols(current(spark, lake), instruments, time.time_ns())
    code = digest(
        canonical(
            {p.name: digest(p.read_bytes()) for p in (project / "src/marketlake").glob("*.py")}
        )
    )
    versions = _versions(spark, lake)
    pid = publication_id(
        spark, lake, versions["silver"], transform_signature(digest(CATALOG.read_bytes()))
    )
    out = directory / pid
    out.mkdir()
    write_gold(aggregate(frame), out, None, [])
    exports = {name: export_table(spark, out, name) for name in TABLES}
    validate_daily(out)
    versions.update({t: 0 for t in (*TABLES, "instrument_dim")})
    result = dict(
        publication_id=pid,
        parent_id=parent,
        batch_ids=batch_ids,
        table_versions=versions,
        exports=exports,
        code_hash=code,
        config_hash=digest(canonical(cfg)),
        available_at_ns=time.time_ns(),
        validation="PASSED",
    )
    (out / "manifest.json").write_bytes(canonical(result))
    bundle(out, cap)
    print(
        json.dumps(
            {"job_run": run_id, "export": str(out), "manifest_sha256": digest(canonical(result))}
        )
    )
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--project", type=Path, required=True)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--parent")
    parser.add_argument("--inputs", nargs="+", required=True)
    parser.add_argument("--execute", action="store_true", required=True)
    args = parser.parse_args()
    sys.path.insert(0, str(args.project / "src"))
    from pyspark.sql import SparkSession

    from marketlake.bridge import configuration

    cfg = configuration(args.config, live=True)
    spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
    host = spark.conf.get("spark.databricks.workspaceUrl", "")
    if not host or host != cfg["workspace_host"].removeprefix("https://").rstrip("/"):
        raise ValueError("workspace mismatch")
    execute(spark, args.project, cfg, args.run_id, args.parent, args.inputs)


if __name__ == "__main__":
    main()
