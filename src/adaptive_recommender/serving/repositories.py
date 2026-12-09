"""Storage repositories for serving (Plan 2 §3.4, schema v2).

Read-only: the API never writes session intent (D-08; the stream job is the only writer of
``session_intent_v2``). Three implementations share one interface: Cassandra (lake and fixture
keyspaces), Parquet (fixture Gold artifacts) and in-memory (unit tests).
"""

from __future__ import annotations

import sys
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable, Mapping

from adaptive_recommender.common.config import Settings
from adaptive_recommender.common.lake_rules import GLOBAL_CATEGORY_KEY, GLOBAL_POPULAR_SIZE

GLOBAL_POPULAR_POOL = 200  # size of the in-memory global popularity list
GLOBAL_POPULAR_TTL_SECONDS = 600.0
BULK_CONCURRENCY = 20


@dataclass(frozen=True)
class Candidate:
    user_id: str
    rank: int
    product_id: int
    als_score: float
    model_run_id: str | None = None


@dataclass(frozen=True)
class ProductStat:
    product_id: int
    category_code: str | None
    brand: str | None
    event_count: int
    unique_users: int
    average_price: float | None
    popularity_score: float = 0.0
    category_id: int | None = None
    category_key: str | None = None  # D-05 key; fixture data without it uses category_code


@dataclass(frozen=True)
class CategoryProduct:
    category_key: str
    rank: int
    product_id: int
    popularity_score: float


@dataclass(frozen=True)
class CategoryStat:
    """One category of the catalogue, ranked by the October events of its products (``product_stats``)."""

    category_key: str
    category_code: str | None
    event_count: int
    product_count: int


def rank_categories(products: Iterable[ProductStat], limit: int) -> list[CategoryStat]:
    """Most popular categories: sum of ``event_count`` per ``category_key`` (desc), ties by key."""
    totals: dict[str, list] = {}
    for p in products:
        key = p.category_key or p.category_code
        if not key:
            continue
        t = totals.setdefault(key, [p.category_code, 0, 0])
        t[0] = t[0] or p.category_code
        t[1] += int(p.event_count or 0)
        t[2] += 1
    ranked = sorted(totals.items(), key=lambda kv: (-kv[1][1], kv[0]))
    return [CategoryStat(k, v[0], v[1], v[2]) for k, v in ranked[:limit]]


def complete_categories(keys: Iterable[str], stats: Iterable[CategoryStat]) -> list[CategoryStat]:
    """P12.7: one ``CategoryStat`` per key (``__global__`` excluded); keys without ``product_stats`` rows get zero counts.
    Order: ``stats`` order (event_count desc) for keys found there, then the rest by key."""
    by_key = {c.category_key: c for c in stats}
    wanted = {k for k in keys if k and k != GLOBAL_CATEGORY_KEY}
    known = [c for c in by_key.values() if c.category_key in wanted]
    missing = sorted(wanted - set(by_key))
    return known + [CategoryStat(k, None if k.startswith("cid:") else k, 0, 0) for k in missing]


@dataclass(frozen=True)
class SessionWindow:
    """One ``session_intent_v2`` row."""

    user_key: str
    user_session: str
    category_key: str
    window_start: datetime
    raw_score: float
    event_count: int
    last_event_time: datetime
    max_ingest_time: datetime | None = None
    processed_time: datetime | None = None


def _with_category_key(p: ProductStat) -> ProductStat:
    if p.category_key or not p.category_code:
        return p
    return ProductStat(p.product_id, p.category_code, p.brand, p.event_count, p.unique_users, p.average_price,
                       p.popularity_score, p.category_id, p.category_code)


def _popular_order(p: ProductStat) -> tuple:
    return (-p.popularity_score, -p.event_count, p.product_id)


class BaseServingRepository(ABC):
    """Abstract interface isolating storage from serving logic (read-only)."""

    @abstractmethod
    def get_candidates(self, user_id: str, limit: int = 50) -> list[Candidate]:
        """Precomputed ALS candidates for a user, ordered by rank."""

    @abstractmethod
    def get_products(self, limit: int = 20) -> list[ProductStat]:
        """Globally most popular products (popularity_score desc, event_count desc, product_id asc)."""

    @abstractmethod
    def get_product(self, product_id: int) -> ProductStat | None:
        """One product."""

    def get_products_bulk(self, product_ids: Iterable[int]) -> dict[int, ProductStat]:
        """Products by id in one call (no per-item round trip); unknown ids are absent."""
        out: dict[int, ProductStat] = {}
        for pid in dict.fromkeys(product_ids):
            p = self.get_product(pid)
            if p is not None:
                out[pid] = p
        return out

    @abstractmethod
    def get_category_popular(self, category_key: str, limit: int = 20) -> list[CategoryProduct]:
        """Top products of a category (``category_popularity``), ordered by rank."""

    def get_top_categories(self, limit: int = 8) -> list[CategoryStat]:
        """Most popular category keys (P12.6 category picker); default: over the global popularity pool."""
        return rank_categories(self.get_products(limit=GLOBAL_POPULAR_POOL), limit)

    def get_all_categories(self) -> list[CategoryStat]:
        """Every category key with rows in ``category_popularity`` (P12.7 category selector), with its product count.
        Default: the categories of the global popularity pool."""
        return rank_categories(self.get_products(limit=GLOBAL_POPULAR_POOL), sys.maxsize)

    @abstractmethod
    def get_user_brand_affinity(self, user_id: str) -> dict[str, float]:
        """``{brand: share}`` (empty when unknown)."""

    @abstractmethod
    def get_session_windows(self, user_key: str, user_session: str) -> list[SessionWindow]:
        """All ``session_intent_v2`` window rows of one session."""

    @abstractmethod
    def is_healthy(self) -> tuple[bool, str]:
        """Operational health and a descriptive message."""


class InMemoryServingRepository(BaseServingRepository):
    """In-memory repository for fast unit tests and isolated fixtures."""

    def __init__(self, candidates: list[Candidate] | None = None, products: list[ProductStat] | None = None,
                 session_windows: list[SessionWindow] | None = None,
                 brand_affinity: Mapping[str, Mapping[str, float]] | None = None,
                 category_popular: Mapping[str, list[CategoryProduct]] | None = None) -> None:
        self._candidates: dict[str, list[Candidate]] = {}
        for c in candidates or []:
            self._candidates.setdefault(c.user_id, []).append(c)
        for u in self._candidates:
            self._candidates[u].sort(key=lambda x: (x.rank, -x.als_score))
        self._products: dict[int, ProductStat] = {p.product_id: _with_category_key(p) for p in (products or [])}
        self._windows: list[SessionWindow] = list(session_windows or [])
        self._brand = {u: dict(v) for u, v in (brand_affinity or {}).items()}
        self._category_popular = {k: sorted(v, key=lambda c: c.rank) for k, v in (category_popular or {}).items()}

    def get_candidates(self, user_id: str, limit: int = 50) -> list[Candidate]:
        return self._candidates.get(user_id, [])[:limit]

    def get_products(self, limit: int = 20) -> list[ProductStat]:
        return sorted(self._products.values(), key=_popular_order)[:limit]

    def get_product(self, product_id: int) -> ProductStat | None:
        return self._products.get(product_id)

    def get_products_bulk(self, product_ids: Iterable[int]) -> dict[int, ProductStat]:
        return {pid: self._products[pid] for pid in dict.fromkeys(product_ids) if pid in self._products}

    def get_category_popular(self, category_key: str, limit: int = 20) -> list[CategoryProduct]:
        if category_key in self._category_popular:
            return self._category_popular[category_key][:limit]
        in_category = sorted((p for p in self._products.values() if p.category_key == category_key), key=_popular_order)
        return [CategoryProduct(category_key, i, p.product_id, p.popularity_score)
                for i, p in enumerate(in_category[:limit], start=1)]

    def get_top_categories(self, limit: int = 8) -> list[CategoryStat]:
        return rank_categories(self._products.values(), limit)

    def get_all_categories(self) -> list[CategoryStat]:
        # get_category_popular falls back to the products of a key, so every product category "has rows" here too
        keys = [*self._category_popular, *(p.category_key for p in self._products.values())]
        return complete_categories(keys, rank_categories(self._products.values(), sys.maxsize))

    def get_user_brand_affinity(self, user_id: str) -> dict[str, float]:
        return dict(self._brand.get(user_id, {}))

    def get_session_windows(self, user_key: str, user_session: str) -> list[SessionWindow]:
        return [w for w in self._windows if w.user_key == user_key and w.user_session == user_session]

    def is_healthy(self) -> tuple[bool, str]:
        return True, "in-memory repository healthy"


class ParquetServingRepository(InMemoryServingRepository):
    """Fixture repository: Gold artifacts written by ``batch.run_sample`` (Parquet), loaded once into memory.

    Fixture Gold has no brand affinity or session windows: both are empty here.
    """

    def __init__(self, data_root: Path | str | None = None) -> None:
        super().__init__()
        self.data_root = Path(data_root if data_root is not None else Settings.from_env().data_dir)
        self.candidates_path = self.data_root / "gold" / "als_candidates"
        self.product_stats_path = self.data_root / "gold" / "product_stats"
        self._loaded = False
        self._load_caches()

    def _load_caches(self) -> None:
        self._loaded = False
        if not self.product_stats_path.exists() or not self.candidates_path.exists():
            return
        try:
            import pyarrow.parquet as pq

            raw_products = pq.read_table(str(self.product_stats_path)).to_pylist()
            max_events = max(max((int(r.get("event_count", 0)) for r in raw_products), default=1), 1)
            products: dict[int, ProductStat] = {}
            for r in raw_products:
                pid = int(r["product_id"])
                ev = int(r.get("event_count", 0))
                pop = r.get("popularity_score")
                products[pid] = _with_category_key(ProductStat(
                    product_id=pid, category_code=r.get("category_code"), brand=r.get("brand"), event_count=ev,
                    unique_users=int(r.get("unique_users", 0)),
                    average_price=float(r["average_price"]) if r.get("average_price") is not None else None,
                    popularity_score=float(pop) if pop is not None else round(ev / max_events, 4),
                    category_id=int(r["category_id"]) if r.get("category_id") is not None else None,
                    category_key=r.get("category_key")))
            candidates: dict[str, list[Candidate]] = {}
            for r in pq.read_table(str(self.candidates_path)).to_pylist():
                uid = str(r["user_id"])
                candidates.setdefault(uid, []).append(
                    Candidate(uid, int(r["rank"]), int(r["product_id"]), float(r["als_score"])))
            for uid in candidates:
                candidates[uid].sort(key=lambda x: (x.rank, -x.als_score))
            self._products, self._candidates = products, candidates
            self._loaded = True
        except Exception:  # noqa: BLE001 - reported by is_healthy
            self._products, self._candidates = {}, {}

    def reload(self) -> None:
        self._load_caches()

    def is_healthy(self) -> tuple[bool, str]:
        if not self.candidates_path.exists() or not self.product_stats_path.exists():
            return False, f"Gold data paths missing in {self.data_root}"
        if not self._loaded:
            self._load_caches()
        if not self._loaded:
            return False, "Failed to parse Parquet gold data"
        return True, f"Parquet storage ready ({len(self._candidates)} users, {len(self._products)} products)"


class CassandraServingRepository(BaseServingRepository):
    """Cassandra-backed repository (keyspace from ``Settings.cassandra_keyspace``: ``ecommerce`` = lake,
    ``ecommerce_fixture`` = fixture data, D-25). Reads only."""

    PRODUCT_COLUMNS = ("product_id, category_id, category_code, category_key, brand, event_count, unique_users, "
                       "average_price, popularity_score")

    def __init__(self, host: str | None = None, port: int | None = None, keyspace: str | None = None) -> None:
        settings = Settings.from_env() if None in (host, port, keyspace) else None
        self.host = host if host is not None else settings.cassandra_host
        self.port = port if port is not None else settings.cassandra_port
        self.keyspace = keyspace if keyspace is not None else settings.cassandra_keyspace
        self._cluster = None
        self._session = None
        self._prepared: dict[str, Any] = {}
        self._popular: tuple[float, list[ProductStat]] | None = None
        self._categories: tuple[float, list[CategoryStat]] | None = None  # every category of product_stats, ranked
        self._all_categories: tuple[float, list[CategoryStat]] | None = None
        self.global_source: str | None = None  # "precomputed" | "scan" once get_products has run
        self._connect()

    def _connect(self) -> None:
        try:
            from cassandra.cluster import Cluster

            self._cluster = Cluster([self.host], port=self.port, connect_timeout=3.0)
            self._session = self._cluster.connect(self.keyspace)
            self._prepared = {}
        except Exception:  # noqa: BLE001
            self._cluster = None
            self._session = None

    def _stmt(self, cql: str):
        if cql not in self._prepared:
            self._prepared[cql] = self._session.prepare(cql)
        return self._prepared[cql]

    def _ready(self) -> bool:
        if self._session is None:
            self._connect()
        return self._session is not None

    def _warn(self, what: str, exc: Exception) -> None:
        print(f"Warning: Cassandra {what} failed: {type(exc).__name__}: {exc}", file=sys.stderr)

    @staticmethod
    def _product(r: Any) -> ProductStat:
        return _with_category_key(ProductStat(
            product_id=r.product_id, category_code=r.category_code, brand=r.brand, event_count=r.event_count or 0,
            unique_users=r.unique_users or 0, average_price=r.average_price,
            popularity_score=r.popularity_score or 0.0, category_id=r.category_id, category_key=r.category_key))

    def get_candidates(self, user_id: str, limit: int = 50) -> list[Candidate]:
        if not self._ready():
            return []
        try:
            rows = self._session.execute(self._stmt(
                "SELECT user_id, rank, product_id, als_score, model_run_id FROM recommendation_candidates "
                "WHERE user_id = ? LIMIT ?"), (user_id, limit))
            return [Candidate(r.user_id, r.rank, r.product_id, r.als_score, r.model_run_id) for r in rows]
        except Exception as exc:  # noqa: BLE001
            self._warn("get_candidates", exc)
            return []

    def get_products(self, limit: int = 20) -> list[ProductStat]:
        """Global popularity. Primary source: the list precomputed at seed time (``category_popularity`` partition
        ``__global__``, P4A-C2), one small partition read plus one bulk product read. Fallback when that partition is
        absent: scan ``product_stats`` once (Cassandra cannot sort across partitions). Either result is cached for
        ``GLOBAL_POPULAR_TTL_SECONDS``; ``global_source`` says which one was used."""
        now = time.monotonic()
        if self._popular is not None and now - self._popular[0] < GLOBAL_POPULAR_TTL_SECONDS:
            return self._popular[1][:limit]
        if not self._ready():
            return []
        try:
            ids = [c.product_id for c in self.get_category_popular(GLOBAL_CATEGORY_KEY, GLOBAL_POPULAR_SIZE)]
            if ids:
                bulk = self.get_products_bulk(ids)
                top = [bulk[i] for i in ids if i in bulk]
                if top:
                    self.global_source = "precomputed"
                    self._popular = (now, top[:GLOBAL_POPULAR_POOL])
                    return self._popular[1][:limit]
            stmt = self._stmt(f"SELECT {self.PRODUCT_COLUMNS} FROM product_stats")
            stmt.fetch_size = 5000
            top = sorted((self._product(r) for r in self._session.execute(stmt)), key=_popular_order)
            self.global_source = "scan"
            self._popular = (now, top[:GLOBAL_POPULAR_POOL])
            return self._popular[1][:limit]
        except Exception as exc:  # noqa: BLE001
            self._warn("get_products", exc)
            return self._popular[1][:limit] if self._popular else []

    def get_top_categories(self, limit: int = 8) -> list[CategoryStat]:
        """One scan of ``product_stats`` (Cassandra cannot aggregate across partitions), summed per category and
        cached for ``GLOBAL_POPULAR_TTL_SECONDS`` like the global list; a failed scan keeps the last cached ranking."""
        now = time.monotonic()
        if self._categories is not None and now - self._categories[0] < GLOBAL_POPULAR_TTL_SECONDS:
            return self._categories[1][:limit]
        if not self._ready():
            return []
        try:
            stmt = self._stmt("SELECT category_code, category_key, event_count FROM product_stats")
            stmt.fetch_size = 5000
            rows = (ProductStat(0, r.category_code, None, r.event_count or 0, 0, None, category_key=r.category_key)
                    for r in self._session.execute(stmt))
            self._categories = (now, rank_categories((_with_category_key(p) for p in rows), sys.maxsize))
            return self._categories[1][:limit]
        except Exception as exc:  # noqa: BLE001
            self._warn("get_top_categories", exc)
            return self._categories[1][:limit] if self._categories else []

    def get_all_categories(self) -> list[CategoryStat]:
        """P12.7: the partition keys of ``category_popularity`` (``SELECT DISTINCT``, ``__global__`` excluded) with
        the per-category counts of the ``product_stats`` scan; cached for ``GLOBAL_POPULAR_TTL_SECONDS``, a failed
        read keeps the last list."""
        now = time.monotonic()
        if self._all_categories is not None and now - self._all_categories[0] < GLOBAL_POPULAR_TTL_SECONDS:
            return list(self._all_categories[1])
        if not self._ready():
            return []
        try:
            stmt = self._stmt("SELECT DISTINCT category_key FROM category_popularity")
            stmt.fetch_size = 5000
            keys = [r.category_key for r in self._session.execute(stmt)]
            stats = self.get_top_categories(limit=sys.maxsize)
            self._all_categories = (now, complete_categories(keys, stats))
            return list(self._all_categories[1])
        except Exception as exc:  # noqa: BLE001
            self._warn("get_all_categories", exc)
            return list(self._all_categories[1]) if self._all_categories else []

    def get_product(self, product_id: int) -> ProductStat | None:
        if not self._ready():
            return None
        try:
            row = self._session.execute(self._stmt(
                f"SELECT {self.PRODUCT_COLUMNS} FROM product_stats WHERE product_id = ?"), (product_id,)).one()
            return self._product(row) if row else None
        except Exception as exc:  # noqa: BLE001
            self._warn("get_product", exc)
            return None

    def get_products_bulk(self, product_ids: Iterable[int]) -> dict[int, ProductStat]:
        """Prepared single-key reads executed concurrently (one round trip of wall time, not N)."""
        ids = list(dict.fromkeys(product_ids))
        if not ids or not self._ready():
            return {}
        try:
            from cassandra.concurrent import execute_concurrent_with_args

            stmt = self._stmt(f"SELECT {self.PRODUCT_COLUMNS} FROM product_stats WHERE product_id = ?")
            results = execute_concurrent_with_args(self._session, stmt, [(i,) for i in ids],
                                                   concurrency=BULK_CONCURRENCY, raise_on_first_error=True)
            out: dict[int, ProductStat] = {}
            for ok, rows in results:
                row = rows.one() if ok else None
                if row:
                    out[row.product_id] = self._product(row)
            return out
        except Exception as exc:  # noqa: BLE001
            self._warn("get_products_bulk", exc)
            return {}

    def get_category_popular(self, category_key: str, limit: int = 20) -> list[CategoryProduct]:
        if not self._ready():
            return []
        try:
            rows = self._session.execute(self._stmt(
                "SELECT category_key, rank, product_id, popularity_score FROM category_popularity "
                "WHERE category_key = ? LIMIT ?"), (category_key, limit))
            return [CategoryProduct(r.category_key, r.rank, r.product_id, r.popularity_score or 0.0) for r in rows]
        except Exception as exc:  # noqa: BLE001
            self._warn("get_category_popular", exc)
            return []

    def get_user_brand_affinity(self, user_id: str) -> dict[str, float]:
        if not self._ready():
            return {}
        try:
            rows = self._session.execute(self._stmt("SELECT brand, share FROM user_brand_affinity WHERE user_id = ?"),
                                         (user_id,))
            return {r.brand: float(r.share) for r in rows if r.brand and r.share is not None}
        except Exception as exc:  # noqa: BLE001
            self._warn("get_user_brand_affinity", exc)
            return {}

    def get_session_windows(self, user_key: str, user_session: str) -> list[SessionWindow]:
        if not self._ready():
            return []
        try:
            rows = self._session.execute(self._stmt(
                "SELECT user_key, user_session, category_key, window_start, raw_score, event_count, last_event_time, "
                "max_ingest_time, processed_time FROM session_intent_v2 WHERE user_key = ? AND user_session = ?"),
                (user_key, user_session))
            return [SessionWindow(r.user_key, r.user_session, r.category_key, r.window_start, r.raw_score or 0.0,
                                  r.event_count or 0, r.last_event_time, r.max_ingest_time, r.processed_time)
                    for r in rows]
        except Exception as exc:  # noqa: BLE001
            self._warn("get_session_windows", exc)
            return []

    def is_healthy(self) -> tuple[bool, str]:
        if not self._ready():
            return False, f"Cannot connect to Cassandra at {self.host}:{self.port} (keyspace {self.keyspace})"
        try:
            row = self._session.execute("SELECT release_version FROM system.local").one()
            return True, f"Cassandra cluster online (v{row.release_version}, keyspace={self.keyspace})"
        except Exception as exc:  # noqa: BLE001
            return False, f"Cassandra query error: {exc}"


def resolve_serving_repository(storage_type: str | None = None, data_dir: Path | str | None = None,
                               cassandra_host: str | None = None, cassandra_port: int | None = None,
                               cassandra_keyspace: str | None = None) -> BaseServingRepository:
    """Active repository: Cassandra when healthy, else Parquet fixture data. ``None`` arguments come from ``Settings``."""
    settings = Settings.from_env()
    data_dir = data_dir if data_dir is not None else settings.data_dir
    cassandra_host = cassandra_host or settings.cassandra_host
    cassandra_port = cassandra_port or settings.cassandra_port
    cassandra_keyspace = cassandra_keyspace or settings.cassandra_keyspace
    if storage_type != "parquet":
        try:
            repo = CassandraServingRepository(host=cassandra_host, port=cassandra_port, keyspace=cassandra_keyspace)
            healthy, _ = repo.is_healthy()
            if healthy:
                return repo
        except Exception:  # noqa: BLE001
            pass
    return ParquetServingRepository(data_root=data_dir)
