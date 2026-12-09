"""Shared scoring (Plan 2 §3.6, authoritative) - pure functions, no I/O.

Every module that ranks products (API, offline evaluation, contract tests) calls this file; no other
module combines the weights. Numbered comments refer to the steps of §3.6.

Inputs per request: candidates ``[(product_id, als_score)]``, product metadata (``category_key``, ``brand``,
``popularity_score`` in [0, 1]), session window rows ``[(category_key, window_start, raw_score, last_event_time)]``,
user brand shares ``{brand: share}`` and a :class:`RankingConfig`.
"""

from __future__ import annotations

import json
import math
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping, Sequence

COMPONENTS = ("als", "session_intent", "popularity", "brand")  # fixed order; also the reason tie-break order
REASON_BY_COMPONENT = {"als": "long_term_preference", "session_intent": "session_intent",
                       "popularity": "popular", "brand": "brand_affinity"}
REASON_SESSION_CATEGORY_POPULAR = "session_category_popular"
ROUTES = ("known_user", "session_only", "global_popular")
DECAY_REFERENCES = ("auto", "event_time", "now")
WEIGHT_SUM_TOLERANCE = 1e-6
AUTO_EVENT_TIME_AGE = timedelta(days=1)


class ScoringConfigError(ValueError):
    """ranking.json is invalid (reported at startup, never at request time)."""


# ------------------------------------------------------------------ config
@dataclass(frozen=True)
class RankingConfig:
    config_version: str
    weights: Mapping[str, float]  # keys: als, session_intent, popularity, brand; sum == 1
    intent_half_life_minutes: float
    candidate_expansion: bool
    expansion_per_category: int
    expansion_top_categories: int
    expansion_min_share: float
    decay_reference: str
    exclude_purchased_in_session: bool
    session_weights: Mapping[str, float]
    als_interaction_weights: Mapping[str, float]


def parse_ranking_config(raw: Mapping[str, Any]) -> RankingConfig:
    """Validate and freeze a decoded ranking.json (weights must sum to 1 within 1e-6)."""
    try:
        weights = {k: float(v) for k, v in raw["weights"].items()}
        cfg = RankingConfig(
            config_version=str(raw["config_version"]),
            weights=weights,
            intent_half_life_minutes=float(raw["intent_half_life_minutes"]),
            candidate_expansion=bool(raw["candidate_expansion"]),
            expansion_per_category=int(raw["expansion_per_category"]),
            expansion_top_categories=int(raw["expansion_top_categories"]),
            expansion_min_share=float(raw["expansion_min_share"]),
            decay_reference=str(raw["decay_reference"]),
            exclude_purchased_in_session=bool(raw["exclude_purchased_in_session"]),
            session_weights={k: float(v) for k, v in raw["session_weights"].items()},
            als_interaction_weights={k: float(v) for k, v in raw["als_interaction_weights"].items()},
        )
    except (KeyError, TypeError, ValueError, AttributeError) as exc:
        raise ScoringConfigError(f"invalid ranking config: {type(exc).__name__}: {exc}") from exc
    if set(cfg.weights) != set(COMPONENTS):
        raise ScoringConfigError(f"weights must have exactly the keys {list(COMPONENTS)}, got {sorted(cfg.weights)}")
    if any(w < 0 for w in cfg.weights.values()):
        raise ScoringConfigError("weights must be non-negative")
    total = sum(cfg.weights.values())
    if abs(total - 1.0) > WEIGHT_SUM_TOLERANCE:
        raise ScoringConfigError(f"weights must sum to 1 (+/- {WEIGHT_SUM_TOLERANCE}), got {total!r}")
    if cfg.intent_half_life_minutes <= 0:
        raise ScoringConfigError("intent_half_life_minutes must be > 0")
    if cfg.decay_reference not in DECAY_REFERENCES:
        raise ScoringConfigError(f"decay_reference must be one of {DECAY_REFERENCES}")
    if not 0.0 <= cfg.expansion_min_share <= 1.0:
        raise ScoringConfigError("expansion_min_share must be in [0, 1]")
    return cfg


def load_ranking_config(path: str | Path) -> RankingConfig:
    try:
        raw = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ScoringConfigError(f"cannot read ranking config {path}: {exc}") from exc
    return parse_ranking_config(raw)


# ------------------------------------------------------------------ session rows
@dataclass(frozen=True)
class SessionRow:
    """One ``session_intent_v2`` window row (only the fields scoring needs)."""

    category_key: str
    window_start: datetime
    raw_score: float
    last_event_time: datetime


def _utc(ts: datetime) -> datetime:
    return ts.replace(tzinfo=timezone.utc) if ts.tzinfo is None else ts.astimezone(timezone.utc)


def resolve_t_ref(rows: Sequence[SessionRow], now: datetime, decay_reference: str = "auto") -> datetime:
    """(1) Reference time. ``now`` for live serving; for replayed sessions ``max(last_event_time)``.

    ``auto``: event time if every row is older than 1 day, else ``now``. No rows -> ``now``.
    """
    now = _utc(now)
    if not rows or decay_reference == "now":
        return now
    latest = max(_utc(r.last_event_time) for r in rows)
    if decay_reference == "event_time":
        return latest
    return latest if all(now - _utc(r.last_event_time) > AUTO_EVENT_TIME_AGE for r in rows) else now


def decay_factor(age_minutes: float, half_life_minutes: float) -> float:
    """exp(-lambda * age) with lambda = ln 2 / half_life; ages below 0 count as 0."""
    lam = math.log(2.0) / half_life_minutes
    return math.exp(-lam * max(0.0, age_minutes))


def decay_rows(rows: Iterable[SessionRow], t_ref: datetime, half_life_minutes: float) -> list[tuple[str, float]]:
    """(2) Per row: ``decayed = raw_score * exp(-lambda * max(0, t_ref - last_event_time) / 60 s)`` -> (category_key, decayed)."""
    t_ref = _utc(t_ref)
    out = []
    for r in rows:
        age_minutes = (t_ref - _utc(r.last_event_time)).total_seconds() / 60.0
        out.append((r.category_key, r.raw_score * decay_factor(age_minutes, half_life_minutes)))
    return out


def intent_shares(rows: Sequence[SessionRow], t_ref: datetime, cfg: RankingConfig) -> dict[str, float]:
    """(3) ``pos_c = max(0, sum decayed)`` per category; ``share_c = pos_c / sum pos``; all zero -> empty intent ``{}``."""
    sums: dict[str, float] = {}
    for key, value in decay_rows(rows, t_ref, cfg.intent_half_life_minutes):
        sums[key] = sums.get(key, 0.0) + value
    pos = {k: max(0.0, v) for k, v in sums.items()}
    total = sum(pos.values())
    if total <= 0.0:
        return {}
    return {k: v / total for k, v in pos.items() if v > 0.0}


def aggregate_events_to_windows(events: Iterable[Mapping[str, Any]], window_minutes: int,
                                session_weights: Mapping[str, float]) -> list[dict[str, Any]]:
    """Python equivalent of the streaming aggregation (used by evaluation and contract tests).

    ``events``: mappings with ``user_key``, ``user_session``, ``category_key``, ``event_type``, ``event_time``.
    Windows are epoch-aligned tumbling windows of ``window_minutes``; ``raw_score`` is the sum of
    ``session_weights[event_type]`` (unknown types weigh 0); one row per (user_key, user_session, category_key,
    window_start), sorted by that key.
    """
    width = window_minutes * 60
    acc: dict[tuple, dict[str, Any]] = {}
    for e in events:
        t = _utc(e["event_time"])
        start = datetime.fromtimestamp(math.floor(t.timestamp() / width) * width, tz=timezone.utc)
        key = (e["user_key"], e["user_session"], e["category_key"], start)
        row = acc.setdefault(key, {"user_key": key[0], "user_session": key[1], "category_key": key[2],
                                   "window_start": start, "raw_score": 0.0, "event_count": 0, "last_event_time": t})
        row["raw_score"] += float(session_weights.get(e["event_type"], 0.0))
        row["event_count"] += 1
        row["last_event_time"] = max(row["last_event_time"], t)
    return [acc[k] for k in sorted(acc, key=lambda k: (str(k[0]), str(k[1]), str(k[2]), k[3]))]


# ------------------------------------------------------------------ candidates
@dataclass(frozen=True)
class ScoreCandidate:
    product_id: int
    als_score: float | None  # None: expansion / popularity-pool item without an ALS score
    from_expansion: bool = False


def expansion_categories(shares: Mapping[str, float], cfg: RankingConfig) -> list[str]:
    """(4) The session categories to expand: top ``expansion_top_categories`` by share (ties: category_key),
    only those with share >= ``expansion_min_share``; empty when expansion is off."""
    if not cfg.candidate_expansion:
        return []
    top = sorted((c for c, s in shares.items() if s >= cfg.expansion_min_share), key=lambda c: (-shares[c], c))
    return top[: cfg.expansion_top_categories]


def expand_candidates(candidates: Sequence[ScoreCandidate], shares: Mapping[str, float],
                      category_popular: Mapping[str, Sequence[int]], cfg: RankingConfig) -> list[ScoreCandidate]:
    """(4) Add the top ``expansion_per_category`` products of ``category_popularity`` for the top
    ``expansion_top_categories`` session categories whose share >= ``expansion_min_share``.
    Added items have no ALS score; products already present are not duplicated."""
    seen = {c.product_id for c in candidates}
    out = list(candidates)
    for category in expansion_categories(shares, cfg):
        for pid in list(category_popular.get(category, ()))[: cfg.expansion_per_category]:
            if pid not in seen:
                seen.add(pid)
                out.append(ScoreCandidate(pid, None, from_expansion=True))
    return out


def normalize_minmax(values: Sequence[float | None]) -> list[float]:
    """(5) Per-request min-max over the *present* values; missing -> 0; all present values equal -> 1.0."""
    present = [v for v in values if v is not None]
    if not present:
        return [0.0 for _ in values]
    lo, hi = min(present), max(present)
    if hi == lo:
        return [1.0 if v is not None else 0.0 for v in values]
    return [0.0 if v is None else (v - lo) / (hi - lo) for v in values]


# ------------------------------------------------------------------ routes and weights
def choose_route(has_candidates: bool, shares: Mapping[str, float]) -> str:
    """(8) candidates -> known_user; no candidates but intent -> session_only; nothing -> global_popular."""
    if has_candidates:
        return "known_user"
    return "session_only" if shares else "global_popular"


def effective_weights(cfg: RankingConfig, route: str, has_brand: bool = False) -> dict[str, float]:
    """(8) known_user: configured weights. session_only: ``w_als`` redistributed proportionally over the other
    weights. global_popular: there is no ALS and no session intent, so the remaining configured weights are
    redistributed proportionally over popularity and brand when the user has brand shares (P4A-C1; with the
    default config 0.10/0.15 and 0.05/0.15); anonymous users and users without brand shares: popularity only."""
    w = dict(cfg.weights)
    if route == "known_user":
        return w
    if route == "global_popular":
        pop_brand = w["popularity"] + (w["brand"] if has_brand else 0.0)
        if not has_brand or pop_brand <= 0.0:
            return {"als": 0.0, "session_intent": 0.0, "popularity": 1.0, "brand": 0.0}
        return {"als": 0.0, "session_intent": 0.0, "popularity": w["popularity"] / pop_brand,
                "brand": w["brand"] / pop_brand}
    rest = 1.0 - w["als"]
    if rest <= 0.0:
        return {"als": 0.0, "session_intent": 0.0, "popularity": 1.0, "brand": 0.0}
    return {k: (0.0 if k == "als" else v / rest) for k, v in w.items()}


# ------------------------------------------------------------------ scoring
@dataclass(frozen=True)
class ScoredItem:
    product_id: int
    rank: int
    score: float
    components: Mapping[str, float]  # normalized: als, session_intent, popularity, brand
    reason: str
    category_key: str | None
    brand: str | None


def _reason(components: Mapping[str, float], weights: Mapping[str, float], from_expansion: bool) -> str:
    """Component with the largest weighted contribution (ties: als, session_intent, popularity, brand);
    an expansion item whose largest contribution is the session intent is a ``session_category_popular``;
    no contribution at all -> ``popular``."""
    contrib = {c: weights[c] * components[c] for c in COMPONENTS}
    best = max(COMPONENTS, key=lambda c: (contrib[c], -COMPONENTS.index(c)))
    if contrib[best] <= 0.0:
        return REASON_BY_COMPONENT["popularity"]
    if best == "session_intent" and from_expansion:
        return REASON_SESSION_CATEGORY_POPULAR
    return REASON_BY_COMPONENT[best]


def score_items(candidates: Sequence[ScoreCandidate], products: Mapping[int, Any], shares: Mapping[str, float],
                brand_shares: Mapping[str, float], cfg: RankingConfig, route: str,
                purchased: Iterable[int] = ()) -> list[ScoredItem]:
    """(5)-(7) Normalize, combine and order.

    ``products[product_id]`` needs ``category_key``, ``brand`` and ``popularity_score`` (missing product: all 0).
    ``score = w_als*als_norm + w_intent*intent_c + w_pop*pop_norm + w_brand*brand_norm`` (weights per route);
    ordered by score desc then product_id asc; ``exclude_purchased_in_session`` drops ``purchased`` ids.
    """
    weights = effective_weights(cfg, route, has_brand=bool(brand_shares))
    blocked = set(purchased) if cfg.exclude_purchased_in_session else set()
    pool = [c for c in candidates if c.product_id not in blocked]
    als_norm = normalize_minmax([c.als_score for c in pool])
    scored: list[tuple[float, int, ScoredItem]] = []
    for c, a in zip(pool, als_norm):
        p = products.get(c.product_id)
        category_key = getattr(p, "category_key", None)
        brand = getattr(p, "brand", None)
        comps = {
            "als": a,
            "session_intent": float(shares.get(category_key, 0.0)) if category_key else 0.0,
            "popularity": min(1.0, max(0.0, float(getattr(p, "popularity_score", 0.0) or 0.0))),
            "brand": float(brand_shares.get(brand, 0.0)) if brand else 0.0,
        }
        score = sum(weights[k] * comps[k] for k in COMPONENTS)
        item = ScoredItem(product_id=c.product_id, rank=0, score=score, components=comps,
                          reason=_reason(comps, weights, c.from_expansion), category_key=category_key, brand=brand)
        scored.append((score, c.product_id, item))
    scored.sort(key=lambda t: (-t[0], t[1]))
    return [ScoredItem(i.product_id, rank, i.score, i.components, i.reason, i.category_key, i.brand)
            for rank, (_, _, i) in enumerate(scored, start=1)]


@dataclass(frozen=True)
class Ranking:
    items: list[ScoredItem]
    route: str
    shares: Mapping[str, float] = field(default_factory=dict)
    t_ref: datetime | None = None


def rank_request(candidates: Sequence[ScoreCandidate], products: Mapping[int, Any], rows: Sequence[SessionRow],
                 brand_shares: Mapping[str, float], category_popular: Mapping[str, Sequence[int]],
                 global_popular: Sequence[int], cfg: RankingConfig, now: datetime, limit: int,
                 purchased: Iterable[int] = (), shares: Mapping[str, float] | None = None) -> Ranking:
    """One full request: t_ref -> shares -> route -> expansion (+ global pool) -> scores -> top ``limit``.

    ``products`` must hold metadata for every id that can appear (candidates, expansion lists, global pool).
    ``shares``: pass the intent shares the caller already computed for this request so they are computed once
    (P4A-C4); ``None`` computes them here.
    """
    t_ref = resolve_t_ref(rows, now, cfg.decay_reference)
    if shares is None:
        shares = intent_shares(rows, t_ref, cfg)
    route = choose_route(bool(candidates), shares)
    pool = expand_candidates(candidates, shares, category_popular, cfg)
    if route != "known_user":  # session_only / global_popular also draw on the global popularity pool
        seen = {c.product_id for c in pool}
        pool += [ScoreCandidate(pid, None) for pid in global_popular if pid not in seen]
    items = score_items(pool, products, shares, brand_shares, cfg, route, purchased)
    return Ranking(items[:limit], route, shares, t_ref)
