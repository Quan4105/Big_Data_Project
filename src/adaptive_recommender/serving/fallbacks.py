"""Response item type and the cold-start path (thin: ranking itself lives in ``common/scoring.py``)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

from adaptive_recommender.common import scoring

from .repositories import BaseServingRepository

ANONYMOUS_USER_KEYS = frozenset({"", "anonymous", "null", "none"})
GLOBAL_POOL = 100


@dataclass(frozen=True)
class RecommendationItem:
    product_id: int
    rank: int
    score: float
    score_components: dict[str, float]  # normalized: als, session_intent, popularity, brand
    category_key: str | None
    category_code: str | None
    brand: str | None
    price: float | None
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "product_id": self.product_id,
            "rank": self.rank,
            "score": round(self.score, 4),
            "score_components": {k: round(v, 4) for k, v in self.score_components.items()},
            "category_key": self.category_key,
            "category_code": self.category_code,
            "brand": self.brand,
            "price": self.price,
            "reason": self.reason,
        }


def is_anonymous(user_key: str | None) -> bool:
    return user_key is None or user_key.strip().lower() in ANONYMOUS_USER_KEYS


def get_popularity_fallback(repo: BaseServingRepository, cfg: scoring.RankingConfig, limit: int = 10,
                            now: datetime | None = None) -> list[RecommendationItem]:
    """Route ``global_popular``: no user and no session signal -> the popularity component alone."""
    products = repo.get_products(limit=GLOBAL_POOL)
    by_id = {p.product_id: p for p in products}
    ranking = scoring.rank_request([], by_id, [], {}, {}, [p.product_id for p in products], cfg,
                                   now or datetime.now(timezone.utc), limit)
    return [RecommendationItem(i.product_id, i.rank, i.score, dict(i.components), i.category_key,
                               by_id[i.product_id].category_code, i.brand, by_id[i.product_id].average_price, i.reason)
            for i in ranking.items]
