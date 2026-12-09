"""Request orchestration: fetch from the repository, call ``common/scoring.py``, shape the result.

No weights, boosts or ranking arithmetic live here (Plan 2 §3.6 is implemented only in ``scoring.py``).
The ranking config is read once at startup and passed in; ``config_version`` is returned with every result.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Callable, Mapping

from adaptive_recommender.common import scoring

from .fallbacks import RecommendationItem, is_anonymous
from .repositories import BaseServingRepository, ProductStat, SessionWindow

CANDIDATE_POOL = 50  # Top-N ALS candidates read per user
GLOBAL_POOL = 100  # global popularity pool for routes without candidates


@dataclass(frozen=True)
class RecommendationResult:
    items: list[RecommendationItem]
    route: str  # known_user | session_only | global_popular
    intent_updated_at: datetime | None  # max processed_time of the session rows, null without rows
    config_version: str
    shares: Mapping[str, float] = field(default_factory=dict)


@dataclass(frozen=True)
class IntentResult:
    shares: Mapping[str, float]
    intent_updated_at: datetime | None
    config_version: str
    rows: int


def _rows(windows: list[SessionWindow]) -> list[scoring.SessionRow]:
    return [scoring.SessionRow(w.category_key, w.window_start, w.raw_score, w.last_event_time) for w in windows]


def _updated_at(windows: list[SessionWindow]) -> datetime | None:
    stamps = [w.processed_time for w in windows if w.processed_time is not None]
    return max(stamps) if stamps else None


class RecommenderService:
    def __init__(self, repository: BaseServingRepository, config: scoring.RankingConfig,
                 clock: Callable[[], datetime] = lambda: datetime.now(timezone.utc)) -> None:
        self.repo = repository
        self.config = config
        self.clock = clock

    def _windows(self, user_key: str | None, user_session: str | None) -> list[SessionWindow]:
        if not user_key or not user_key.strip() or not user_session or not user_session.strip():
            return []
        return self.repo.get_session_windows(user_key.strip(), user_session.strip())

    def get_intent(self, user_key: str, user_session: str | None, now: datetime | None = None) -> IntentResult:
        windows = self._windows(user_key, user_session)
        rows = _rows(windows)
        t_ref = scoring.resolve_t_ref(rows, now or self.clock(), self.config.decay_reference)
        return IntentResult(scoring.intent_shares(rows, t_ref, self.config), _updated_at(windows),
                            self.config.config_version, len(rows))

    def get_recommendations(self, user_key: str | None, limit: int = 10, user_session: str | None = None,
                            now: datetime | None = None) -> RecommendationResult:
        cfg = self.config
        now = now or self.clock()
        user = None if is_anonymous(user_key) else user_key.strip()
        windows = self._windows(user_key, user_session)
        rows = _rows(windows)
        shares = scoring.intent_shares(rows, scoring.resolve_t_ref(rows, now, cfg.decay_reference), cfg)

        candidates = [scoring.ScoreCandidate(c.product_id, c.als_score)
                      for c in (self.repo.get_candidates(user, CANDIDATE_POOL) if user else [])]
        category_popular = {k: [c.product_id for c in self.repo.get_category_popular(k, cfg.expansion_per_category)]
                            for k in scoring.expansion_categories(shares, cfg)}
        products: dict[int, ProductStat] = {}
        global_pool: list[int] = []
        if not candidates:  # session_only / global_popular draw on the global popularity list
            popular = self.repo.get_products(limit=GLOBAL_POOL)
            products.update({p.product_id: p for p in popular})
            global_pool = [p.product_id for p in popular]
        need = {c.product_id for c in candidates} | {pid for ids in category_popular.values() for pid in ids}
        products.update(self.repo.get_products_bulk(sorted(need - set(products))))
        brand_shares = self.repo.get_user_brand_affinity(user) if user else {}

        ranking = scoring.rank_request(candidates, products, rows, brand_shares, category_popular, global_pool, cfg,
                                       now, limit, shares=shares)  # shares computed once per request (P4A-C4)
        items = []
        for i in ranking.items:
            p = products.get(i.product_id)
            items.append(RecommendationItem(i.product_id, i.rank, i.score, dict(i.components), i.category_key,
                                            p.category_code if p else None, i.brand, p.average_price if p else None,
                                            i.reason))
        return RecommendationResult(items, ranking.route, _updated_at(windows), cfg.config_version, ranking.shares)
