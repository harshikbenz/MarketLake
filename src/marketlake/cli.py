"""Run with PYTHONPATH=src python -m marketlake.cli from the repository root."""

import argparse
import json
from pathlib import Path

from .contracts import integer
from .intake import OUTCOMES, classify, decode_batch
from .manifests import decode, validate_manifest, write_batch
from .synthetic import generate


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["generate", "inspect", "run"])
    parser.add_argument("--config", type=Path, default=Path("configs/local.json"))
    parser.add_argument("--manifest", type=Path)
    parser.add_argument("--lake", type=Path)
    parser.add_argument("--backend", choices=["local"], default="local")
    args = parser.parse_args()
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

    from .engine import local_session
    from .lake import process_batch

    spark = local_session()
    try:
        result = process_batch(
            spark,
            path,
            args.lake or Path(str(config["lake"])),
            integer(config["invalid_limit_ppm"], "limit"),
        )
        print(json.dumps(result, sort_keys=True))
        if result["blocked"]:
            raise SystemExit(2)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
