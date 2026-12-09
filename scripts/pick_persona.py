"""P5-T9: pick the e2e persona from Gold (deterministic) and record the choice.

An October-warm S10 user (``gold.user_profiles`` of the Gold run, 8-100 events, 2+ sessions) whose favourite category is
NOT ``electronics.smartphone`` and who has 50 ALS candidates in the lake keyspace (so the route is ``known_user`` and a live
smartphone session has to move the shelf). The smallest ``user_id`` that qualifies wins, so every run picks the same user.
Writes ``evidence/e2e/persona-<gold_run>.json``. Reads Iceberg with ``spark.sql.iceberg.vectorization.enabled=false`` and
Cassandra read-only.

    python scripts/pick_persona.py [--gold-run-id 20261130T085535Z] [--category-to-avoid electronics.smartphone]
"""

from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

from adaptive_recommender.batch import lake
from adaptive_recommender.common.config import LAKE_KEYSPACE, Settings

OUT_DIR = Path("evidence/e2e")


def candidate_count(settings: Settings, user_id: str) -> int:
    from cassandra.cluster import Cluster

    cluster = Cluster([settings.cassandra_host], port=settings.cassandra_port, connect_timeout=10.0)
    try:
        session = cluster.connect(LAKE_KEYSPACE)
        return len(list(session.execute("SELECT rank FROM recommendation_candidates WHERE user_id = %s", (user_id,))))
    finally:
        cluster.shutdown()


def main(argv: list[str] | None = None) -> int:
    settings = Settings.from_env()
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--gold-run-id", default="20261130T085535Z")
    p.add_argument("--category-to-avoid", default="electronics.smartphone")
    args = p.parse_args(argv)
    tables = lake.LakeTables(settings.lake_catalog)
    spark = lake.build_lake_spark("pick-persona", settings)
    try:
        rows = (spark.table(tables.gold("user_profiles")).where(f"run_id = '{args.gold_run_id}'")
                .where(f"favorite_category_key IS NOT NULL AND favorite_category_key <> '{args.category_to_avoid}'")
                .where("total_events BETWEEN 8 AND 100 AND sessions >= 2")
                .select("user_id", "favorite_category_key", "favorite_brand", "total_events", "sessions", "total_purchases")
                .orderBy("user_id").limit(25).collect())
    finally:
        spark.stop()
    for row in rows:
        n = candidate_count(settings, row["user_id"])
        if n >= 50:
            persona = {"gold_run_id": args.gold_run_id, "user_id": row["user_id"],
                       "favorite_category_key": row["favorite_category_key"], "favorite_brand": row["favorite_brand"],
                       "total_events": row["total_events"], "sessions": row["sessions"],
                       "total_purchases": row["total_purchases"], "als_candidates_in_cassandra": n,
                       "rule": f"smallest user_id with 8-100 events, >= 2 sessions, favourite category != {args.category_to_avoid}, 50 candidates",
                       "picked_at": datetime.now(timezone.utc).isoformat(), "iceberg_vectorization_enabled": False}
            OUT_DIR.mkdir(parents=True, exist_ok=True)
            path = OUT_DIR / f"persona-{args.gold_run_id}.json"
            path.write_text(json.dumps(persona, indent=2) + "\n", encoding="utf-8")
            print(json.dumps(persona, indent=2))
            print(f"recorded: {path}")
            return 0
    print("no qualifying persona found among the first 25 candidates")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
