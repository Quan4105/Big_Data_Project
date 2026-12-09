"""P4-T1 smoke: the schema v2 repository reads against a real Cassandra keyspace (read-only).

    python scripts/check_serving_cassandra.py [--keyspace ecommerce] [--out evidence/commands/p4-serving-smoke.txt]
"""

from __future__ import annotations

import argparse
import time
from pathlib import Path

from adaptive_recommender.common.config import Settings
from adaptive_recommender.common.scoring import load_ranking_config
from adaptive_recommender.serving.repositories import CassandraServingRepository
from adaptive_recommender.serving.reranker import RecommenderService


def main() -> int:
    settings = Settings.from_env()
    p = argparse.ArgumentParser()
    p.add_argument("--keyspace", default=settings.cassandra_keyspace)
    p.add_argument("--out", default=None)
    args = p.parse_args()
    lines: list[str] = []

    def emit(text: str) -> None:
        print(text, flush=True)
        lines.append(text)

    repo = CassandraServingRepository(keyspace=args.keyspace)
    ok, msg = repo.is_healthy()
    emit(f"health: {ok} {msg}")
    if not ok:
        return 1
    svc = RecommenderService(repo, load_ranking_config(settings.ranking_config_path))
    row = repo._session.execute("SELECT user_id FROM recommendation_candidates LIMIT 1").one()
    user = row.user_id if row else None
    emit(f"sample user: {user}")
    t = time.monotonic()
    cands = repo.get_candidates(user, 50) if user else []
    emit(f"get_candidates: {len(cands)} rows, ranks {cands[0].rank if cands else None}..{cands[-1].rank if cands else None}, "
         f"model_run_id={cands[0].model_run_id if cands else None} ({time.monotonic() - t:.3f} s)")
    ids = [c.product_id for c in cands]
    t = time.monotonic()
    bulk = repo.get_products_bulk(ids)
    emit(f"get_products_bulk({len(ids)} ids): {len(bulk)} found ({time.monotonic() - t:.3f} s)")
    first = next(iter(bulk.values()), None)
    if first is not None:
        emit(f"first product: id={first.product_id} category_key={first.category_key} brand={first.brand} "
             f"popularity={first.popularity_score}")
        t = time.monotonic()
        cp = repo.get_category_popular(first.category_key, 20) if first.category_key else []
        emit(f"get_category_popular({first.category_key}): {len(cp)} rows ({time.monotonic() - t:.3f} s)")
    t = time.monotonic()
    emit(f"get_user_brand_affinity: {repo.get_user_brand_affinity(user)} ({time.monotonic() - t:.3f} s)")
    emit(f"get_session_windows (session_intent_v2, written by P5 only): {len(repo.get_session_windows(user, 'smoke-session'))} rows")
    t = time.monotonic()
    pop = repo.get_products(5)
    emit(f"get_products (global popular, source={repo.global_source}): top5 {[x.product_id for x in pop]} "
         f"({time.monotonic() - t:.3f} s)")
    t = time.monotonic()
    repo.get_products(5)
    emit(f"get_products (cached): {time.monotonic() - t:.4f} s")
    t = time.monotonic()
    res = svc.get_recommendations(user, limit=10)
    emit(f"get_recommendations(known user): route={res.route} items={len(res.items)} config={res.config_version} "
         f"({time.monotonic() - t:.3f} s) top={[(i.product_id, round(i.score, 4), i.reason) for i in res.items[:3]]}")
    res = svc.get_recommendations(None, limit=5)
    emit(f"get_recommendations(anonymous): route={res.route} items={len(res.items)}")
    if args.out:
        Path(args.out).parent.mkdir(parents=True, exist_ok=True)
        Path(args.out).write_text("\n".join(lines) + "\n", encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
