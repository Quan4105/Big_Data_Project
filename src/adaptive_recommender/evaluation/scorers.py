"""P6-T2 scorers: the five evaluated systems, all ranking through ``common/scoring.py`` (no other module combines weights).

Systems (plan2 section 6):

* ``popularity``: global October popularity (route ``global_popular``: no user, no session)
* ``popularity_session``: popularity + the prefix's session intent (route ``session_only``: category expansion + global pool,
  ``w_als`` redistributed; no user data)
* ``als``: ALS candidates in ALS order (a config with ``w_als = 1``, no expansion)
* ``als_session``: the production formula without candidate expansion
* ``als_session_expansion``: the production formula (candidate expansion on)

Session rows are ``scoring.aggregate_events_to_windows(prefix, 30, session_weights)`` and the decay reference is the target
event time (``decay_reference="now"`` with ``now = t_ref``), i.e. what the API would see at that moment. Features of a point are
computed ONCE; ``rank_point`` scores any number of configs from them (the weight grid needs that).

Everything here is pure Python so it can run inside ``applyInPandas`` and in unit tests. The catalog (popularity, category lists,
brand shares, candidates) must come from October inputs only (checked by ``run_eval``).
"""

from __future__ import annotations

import dataclasses
from collections import namedtuple
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Mapping, Sequence

from adaptive_recommender.common import scoring

SYSTEMS = ("popularity", "popularity_session", "als", "als_session", "als_session_expansion")
WINDOW_MINUTES = 30
POOL_LIMIT = 100_000  # rank over the whole scored pool, not a truncated list
ALS_ONLY_WEIGHTS = {"als": 1.0, "session_intent": 0.0, "popularity": 0.0, "brand": 0.0}

ProductMeta = namedtuple("ProductMeta", "category_key brand popularity_score")


@dataclass(frozen=True)
class Catalog:
    """October-only lookups shared by all points (broadcast to the workers)."""

    products: Mapping[int, ProductMeta]
    category_popular: Mapping[str, Sequence[int]]  # category_key -> product ids by rank
    global_popular: Sequence[int]  # global popularity list, best first


@dataclass(frozen=True)
class PointFeatures:
    t_ref: datetime
    rows: list[scoring.SessionRow]  # session windows of the prefix (config independent)
    candidates: list[scoring.ScoreCandidate]  # ALS Top-N of the user, in ALS order
    brand_shares: Mapping[str, float]  # October user_brand_affinity of the user


def prefix_rows(prefix: Sequence[Mapping[str, Any]], session_weights: Mapping[str, float]) -> list[scoring.SessionRow]:
    """Session window rows of a prefix (events of ONE session, earlier than the target)."""
    events = [{"user_key": "u", "user_session": "s", "category_key": e["category_key"], "event_type": e["event_type"],
               "event_time": e["event_time"]} for e in prefix if e.get("category_key")]
    return [scoring.SessionRow(w["category_key"], w["window_start"], w["raw_score"], w["last_event_time"])
            for w in scoring.aggregate_events_to_windows(events, WINDOW_MINUTES, session_weights)]


def dominant_category(prefix: Sequence[Mapping[str, Any]], session_weights: Mapping[str, float]) -> str | None:
    """Category with the largest summed session weight in the prefix (ties: category_key); None for an empty prefix."""
    totals: dict[str, float] = {}
    for e in prefix:
        if e.get("category_key"):
            totals[e["category_key"]] = totals.get(e["category_key"], 0.0) + float(session_weights.get(e["event_type"], 0.0))
    if not totals:
        return None
    return sorted(totals.items(), key=lambda kv: (-kv[1], kv[0]))[0][0]


def point_features(t_ref: datetime, prefix: Sequence[Mapping[str, Any]], cand_ids: Sequence[int], cand_scores: Sequence[float],
                   brand_shares: Mapping[str, float], session_weights: Mapping[str, float]) -> PointFeatures:
    """Everything that does not depend on the weights / half-life of the config being scored."""
    cands = [scoring.ScoreCandidate(int(p), float(s)) for p, s in zip(cand_ids, cand_scores)]
    return PointFeatures(t_ref, prefix_rows(prefix, session_weights), cands, dict(brand_shares))


def system_config(system: str, cfg: scoring.RankingConfig) -> scoring.RankingConfig:
    """The config a system is scored with: the decay reference is always the target time (``now = t_ref``)."""
    base = dataclasses.replace(cfg, decay_reference="now")
    if system == "popularity":
        return dataclasses.replace(base, candidate_expansion=False)
    if system == "popularity_session":
        return base
    if system == "als":
        return dataclasses.replace(base, weights=ALS_ONLY_WEIGHTS, candidate_expansion=False)
    if system == "als_session":
        return dataclasses.replace(base, candidate_expansion=False)
    if system == "als_session_expansion":
        return base
    raise ValueError(f"unknown system {system!r}; expected one of {SYSTEMS}")


def system_inputs(system: str, f: PointFeatures) -> tuple[list[scoring.ScoreCandidate], list[scoring.SessionRow], Mapping[str, float]]:
    """(candidates, session rows, brand shares) a system is allowed to see."""
    if system == "popularity":
        return [], [], {}
    if system == "popularity_session":
        return [], f.rows, {}
    if system == "als":
        return f.candidates, [], {}
    return f.candidates, f.rows, f.brand_shares


def rank_point(system: str, f: PointFeatures, cfg: scoring.RankingConfig, catalog: Catalog) -> scoring.Ranking:
    """The full scored pool of one system for one point (all items, best first) via ``scoring.rank_request``."""
    candidates, rows, brand = system_inputs(system, f)
    return scoring.rank_request(candidates, catalog.products, rows, brand, catalog.category_popular, catalog.global_popular,
                                system_config(system, cfg), f.t_ref, POOL_LIMIT)


def target_rank(ranking: scoring.Ranking, target_product_id: int) -> int:
    """1-based rank of the target in the scored pool, 0 when the target is not in the pool at all."""
    for item in ranking.items:
        if item.product_id == target_product_id:
            return item.rank
    return 0


def score_point(systems: Sequence[str], f: PointFeatures, target_product_id: int, cfg: scoring.RankingConfig,
                catalog: Catalog, top_k: int = 0) -> list[dict[str, Any]]:
    """One result row per system: target rank (0 = not in pool), pool size and optionally the top-``top_k`` ids."""
    out = []
    for system in systems:
        ranking = rank_point(system, f, cfg, catalog)
        out.append({"system": system, "target_rank": target_rank(ranking, target_product_id),
                    "pool_size": len(ranking.items), "route": ranking.route,
                    "top_items": [i.product_id for i in ranking.items[:top_k]] if top_k else None})
    return out
