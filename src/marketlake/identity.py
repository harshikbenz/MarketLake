"""Stable publication identity for the bounded, single-writer Silver history."""

import hashlib
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as f

from .manifests import canonical, digest


def transform_signature(catalog_hash: str) -> str:
    package = Path(__file__).parent
    schemas = package.parents[1] / "schemas"
    paths = [
        package / f"{name}.py"
        for name in ("contracts", "intake", "lake", "dimensions", "gold", "identity", "snapshots")
    ]
    paths.extend(schemas.glob("*_v1.json"))
    return digest(
        canonical(
            {
                "catalog": catalog_hash,
                "definitions": {p.name: digest(p.read_bytes()) for p in paths},
            }
        )
    )


def publication_id(spark: SparkSession, lake: Path, version: int, signature: str) -> str:
    """Hash every typed logical revision once. File splitting, clock and run IDs cannot affect it."""
    silver = spark.read.format("delta").option("versionAsOf", version).load(str(lake / "silver"))
    cols = sorted(set(silver.columns) - {"first_ingested_at_ns", "first_received_ts_ns"})
    row = f.to_json(f.struct(*cols), options={"ignoreNullFields": "false"})
    values = silver.select(f.sha2(row, 256).alias("token")).orderBy("token")
    h = hashlib.sha256(canonical(["marketlake-1", signature, sorted(silver.select(*cols).dtypes)]))
    for record in values.toLocalIterator():
        h.update(bytes.fromhex(record.token))
    return h.hexdigest()[:32]
