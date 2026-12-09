"""Row counts of the lake serving tables through the Spark Cassandra connector (exact, no CQL count(*) timeouts).

    python scripts/cassandra_counts.py [--keyspace ecommerce] [--label before] [--out evidence/commands/p4-cassandra-counts-before.json]

Run it in the spark-runner container (``tasks.py cassandra-counts``). Read-only.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

TABLES = ("recommendation_candidates", "product_stats", "category_popularity", "user_brand_affinity")
EXPECTED = {"recommendation_candidates": 9838950, "product_stats": 115879, "category_popularity": 31883,
            "user_brand_affinity": 692480}  # P3 seed (Gold 20261130T085535Z + ALS 20261130T122844Z)
EXPECTED_P4 = {**EXPECTED, "category_popularity": 31883 + 200}  # + precomputed global Top-200 (partition __global__)


def main(argv: list[str] | None = None) -> int:
    from adaptive_recommender.common.config import Settings
    from adaptive_recommender.common.spark import build_spark

    settings = Settings.from_env()
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--keyspace", default=settings.cassandra_keyspace)
    p.add_argument("--label", default="check")
    p.add_argument("--out", default=None)
    args = p.parse_args(argv)
    spark = build_spark("cassandra-counts", settings, packages=("cassandra",), extra_conf={"spark.driver.memory": "2g"})
    try:
        counts = {}
        for t in TABLES:
            counts[t] = (spark.read.format("org.apache.spark.sql.cassandra")
                         .options(keyspace=args.keyspace, table=t).load().count())
    finally:
        spark.stop()
    result = {"label": args.label, "keyspace": args.keyspace, "counts": counts, "expected_p3_seed": EXPECTED,
              "matches_p3_seed": counts == EXPECTED, "expected_p4_seed": EXPECTED_P4,
              "matches_p4_seed": counts == EXPECTED_P4, "at": datetime.now(timezone.utc).isoformat()}
    text = json.dumps(result, indent=2)
    print(text)
    if args.out:
        Path(args.out).parent.mkdir(parents=True, exist_ok=True)
        Path(args.out).write_text(text + "\n", encoding="utf-8")
    return 0 if (args.keyspace != "ecommerce" or counts in (EXPECTED, EXPECTED_P4)) else 1


if __name__ == "__main__":
    raise SystemExit(main())
