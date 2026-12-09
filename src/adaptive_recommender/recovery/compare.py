"""Runner-side CLI: compare ``session_intent_v2`` in Cassandra with the ground truth of a replay (P8 R1, R2, R3).

    python -m adaptive_recommender.recovery.compare --segments 500000 [--keyspace ecommerce_fixture] --out evidence/recovery/x.json

Only reads Cassandra (fixture keyspace by default; the lake keyspace is refused, D-25).
"""

from __future__ import annotations

import argparse
import json
from datetime import timezone
from pathlib import Path

from adaptive_recommender.common.config import LAKE_KEYSPACE, Settings
from adaptive_recommender.common.scoring import load_ranking_config
from adaptive_recommender.recovery import ground_truth as gt


def read_actual(settings: Settings, keyspace: str) -> dict[gt.Key, dict]:
    from cassandra.cluster import Cluster

    cluster = Cluster([settings.cassandra_host], port=settings.cassandra_port)
    try:
        session = cluster.connect(keyspace)
        session.default_fetch_size = 5000
        session.default_timeout = 600
        out = {}
        for r in session.execute("SELECT user_key, user_session, category_key, window_start, raw_score, event_count FROM session_intent_v2"):
            ws = r.window_start if r.window_start.tzinfo else r.window_start.replace(tzinfo=timezone.utc)
            out[(r.user_key, r.user_session, r.category_key, ws)] = {"raw_score": r.raw_score, "event_count": r.event_count}
        return out
    finally:
        cluster.shutdown()


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--input", default="data/generated/replay/S10")
    p.add_argument("--segments", required=True, help="e.g. 500000 or 50000,20000@10-10")
    p.add_argument("--keyspace", default="ecommerce_fixture")
    p.add_argument("--out", default=None)
    args = p.parse_args(argv)
    if args.keyspace == LAKE_KEYSPACE:
        print(f"REFUSED: recovery tests use the fixture keyspace, not {LAKE_KEYSPACE}")
        return 2
    settings = Settings.from_env()
    weights = load_ranking_config(settings.ranking_config_path).session_weights
    expected, stats = gt.expected_windows(gt.sent_events(args.input, gt.parse_segments(args.segments)), weights)
    actual = read_actual(settings, args.keyspace)
    result = {"segments": args.segments, "keyspace": args.keyspace, "ground_truth": stats, **gt.compare(expected, actual)}
    text = json.dumps(result, indent=2, default=str)
    print(text)
    if args.out:
        Path(args.out).parent.mkdir(parents=True, exist_ok=True)
        Path(args.out).write_text(text + "\n", encoding="utf-8")
    return 0 if result["equal"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
