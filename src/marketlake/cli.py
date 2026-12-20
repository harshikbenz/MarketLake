"""Run with PYTHONPATH=src python -m marketlake.cli from the repository root."""

import argparse
import json
from contextlib import ExitStack
from datetime import date
from pathlib import Path

from .contracts import integer
from .intake import OUTCOMES, classify, decode_batch
from .manifests import decode, validate_manifest, write_batch
from .synthetic import generate


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "command",
        choices=[
            "generate",
            "inspect",
            "run",
            "publish",
            "backfill",
            "snapshot",
            "health",
            "switch",
            "export",
            "reconcile",
        ],
    )
    parser.add_argument("--config", type=Path, default=Path("configs/local.json"))
    parser.add_argument("--manifest", type=Path)
    parser.add_argument("--lake", type=Path)
    parser.add_argument("--backend", choices=["local", "standalone"], default="local")
    parser.add_argument("--workers", type=int, choices=[1, 2])
    parser.add_argument("--cluster-dir", type=Path, help="new service and event log directory")
    parser.add_argument("--from", dest="start", type=date.fromisoformat)
    parser.add_argument("--to", dest="stop", type=date.fromisoformat)
    parser.add_argument("--publication", help="an approved publication ID or current")
    parser.add_argument("--out", type=Path)
    parser.add_argument("--expected-active")
    parser.add_argument("--reason")
    args = parser.parse_args()
    if args.backend == "standalone":
        if args.command not in ("run", "publish", "backfill") or not args.cluster_dir:
            parser.error("standalone requires run, publish or backfill and a fresh --cluster-dir")
    elif args.cluster_dir or args.workers is not None:
        parser.error("choose --backend standalone to configure workers or logs")
    if args.command == "backfill" and not (args.start and args.stop):
        parser.error("backfill requires --from and --to UTC dates")
    if args.command in ("snapshot", "switch", "export", "reconcile") and not args.publication:
        parser.error("choose --publication current or an explicit ID")
    config = decode(args.config.read_bytes())
    directory = Path(str(config["input"]))
    if args.command == "generate":
        print(write_batch(directory, generate(config)))
        return
    path = args.manifest or directory / "manifest.json"
    if args.command == "inspect":
        batch = validate_manifest(path)
        records = list(decode_batch(batch, set()))
        classify(records, ())
        print("Standalone batch", batch.batch_id)
        print({k: sum(r.outcome == k for r in records) for k in OUTCOMES})
        return

    root = args.lake or Path(str(config["lake"])).parent / "research"
    if args.command in ("switch", "export", "reconcile"):
        from .snapshots import export_snapshot, read_snapshot, switch_snapshot

        if args.command == "switch":
            if not args.expected_active or not args.reason:
                parser.error("switch requires --expected-active and --reason")
            receipt = switch_snapshot(root, args.publication, args.expected_active, args.reason)
        elif args.command == "export":
            if not args.out:
                parser.error("export requires a fresh --out path")
            receipt = export_snapshot(root, args.publication, args.out)
        else:
            from .bridge import compare_readers

            key = read_snapshot(root, args.publication)["publication_id"]
            receipt = compare_readers(root / "publications" / key)
        print(json.dumps(receipt, sort_keys=True, indent=2))
        return
    if args.command in ("snapshot", "health"):
        from .snapshots import health, read_snapshot

        report = health(root) if args.command == "health" else read_snapshot(root, args.publication)
        print(json.dumps(report, sort_keys=True, indent=2))
        return

    from .engine import local_session, managed_standalone
    from .lake import process_batch

    with ExitStack() as stack:
        if args.backend == "standalone":
            spark = stack.enter_context(managed_standalone(args.cluster_dir, args.workers or 2))
        else:
            spark = local_session()
            stack.callback(spark.stop)
        if args.command in ("publish", "backfill"):
            from .pipeline import publish

            receipt = publish(
                spark,
                root,
                path if args.command == "publish" else None,
                rebuild=(args.start, args.stop) if args.command == "backfill" else None,
                limit_ppm=integer(config["invalid_limit_ppm"], "limit"),
            )
            print(json.dumps(receipt, sort_keys=True))
            if receipt.get("status") == "HELD":
                raise SystemExit(2)
            return
        result = process_batch(
            spark,
            path,
            args.lake or Path(str(config["lake"])),
            integer(config["invalid_limit_ppm"], "limit"),
        )
        print(json.dumps(result, sort_keys=True))
        if result["blocked"]:
            raise SystemExit(2)


if __name__ == "__main__":
    main()
