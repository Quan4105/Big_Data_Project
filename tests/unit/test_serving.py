"""Unit tests for the serving repositories and the thin recommender service (P4-T1, P4-T3)."""

import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from adaptive_recommender.common.scoring import load_ranking_config
from adaptive_recommender.serving.fallbacks import get_popularity_fallback
from adaptive_recommender.serving.repositories import (
    BaseServingRepository,
    Candidate,
    CategoryProduct,
    InMemoryServingRepository,
    ProductStat,
    SessionWindow,
)
from adaptive_recommender.serving.reranker import RecommenderService

CFG = load_ranking_config(Path(__file__).resolve().parents[2] / "config" / "ranking.hypothesis.json")  # expectations are written for the hypothesis weights
NOW = datetime(2026, 11, 30, 12, 0, 0, tzinfo=timezone.utc)


def window(user: str, session: str, category: str, raw: float, minutes_ago: float = 0.0,
           processed_ago: float = 0.0) -> SessionWindow:
    t = NOW - timedelta(minutes=minutes_ago)
    return SessionWindow(user, session, category, t, raw, 1, t, t, NOW - timedelta(seconds=processed_ago))


def product(pid: int, category: str, brand: str, pop: float, events: int = 1) -> ProductStat:
    return ProductStat(pid, category, brand, events, 1, 10.0, pop, category_key=category)


class CountingRepository(InMemoryServingRepository):
    """Counts round trips so the tests can prove there is no per-item read."""

    def __init__(self, *a, **k) -> None:
        super().__init__(*a, **k)
        self.calls: dict = {}

    def _count(self, name: str) -> None:
        self.calls[name] = self.calls.get(name, 0) + 1

    def get_product(self, product_id):
        self._count("get_product")
        return super().get_product(product_id)

    def get_products_bulk(self, product_ids):
        self._count("get_products_bulk")
        return super().get_products_bulk(product_ids)


class RepositoryTests(unittest.TestCase):
    def setUp(self) -> None:
        self.products = [product(1, "phones", "apple", 1.0, 10), product(2, "phones", "samsung", 0.5, 5),
                         product(3, "audio", "sony", 0.2, 2)]
        self.repo = InMemoryServingRepository(
            candidates=[Candidate("u", 2, 3, 0.4), Candidate("u", 1, 2, 0.9)], products=self.products,
            session_windows=[window("u", "s1", "phones", 2.0), window("u", "s2", "audio", 1.0)],
            brand_affinity={"u": {"apple": 0.7, "sony": 0.3}})

    def test_interface_is_read_only(self) -> None:
        self.assertFalse(hasattr(BaseServingRepository, "record_session_intent"))
        self.assertFalse(hasattr(self.repo, "record_session_intent"))

    def test_candidates_sorted_by_rank_and_limited(self) -> None:
        self.assertEqual([c.product_id for c in self.repo.get_candidates("u")], [2, 3])
        self.assertEqual(len(self.repo.get_candidates("u", limit=1)), 1)
        self.assertEqual(self.repo.get_candidates("nobody"), [])

    def test_bulk_products_one_call_unknown_absent(self) -> None:
        got = self.repo.get_products_bulk([1, 3, 3, 999])
        self.assertEqual(set(got), {1, 3})

    def test_category_popular_derived_from_products(self) -> None:
        self.assertEqual([c.product_id for c in self.repo.get_category_popular("phones", 5)], [1, 2])
        self.assertEqual(self.repo.get_category_popular("unknown"), [])

    def test_explicit_category_popularity_wins(self) -> None:
        repo = InMemoryServingRepository(products=self.products, category_popular={
            "phones": [CategoryProduct("phones", 2, 2, 0.5), CategoryProduct("phones", 1, 1, 1.0)]})
        self.assertEqual([c.rank for c in repo.get_category_popular("phones")], [1, 2])

    def test_brand_affinity_and_session_windows(self) -> None:
        self.assertEqual(self.repo.get_user_brand_affinity("u"), {"apple": 0.7, "sony": 0.3})
        self.assertEqual(self.repo.get_user_brand_affinity("x"), {})
        self.assertEqual([w.category_key for w in self.repo.get_session_windows("u", "s1")], ["phones"])
        self.assertEqual(self.repo.get_session_windows("u", "none"), [])

    def test_global_popular_order(self) -> None:
        self.assertEqual([p.product_id for p in self.repo.get_products(2)], [1, 2])


class ServiceTests(unittest.TestCase):
    def setUp(self) -> None:
        self.products = [product(101, "phones", "apple", 1.0, 10), product(102, "phones", "samsung", 0.5, 5),
                         product(103, "audio", "sony", 0.2, 2), product(104, "audio", "bose", 0.9, 4)]
        self.candidates = [Candidate("user-A", 1, 102, 0.95), Candidate("user-A", 2, 103, 0.80),
                           Candidate("user-A", 3, 101, 0.10)]

    def service(self, windows=None, brand=None):
        repo = CountingRepository(candidates=self.candidates, products=self.products, session_windows=windows or [],
                                  brand_affinity=brand or {})
        return RecommenderService(repo, CFG, clock=lambda: NOW), repo

    def test_known_user_without_session(self) -> None:
        svc, repo = self.service()
        res = svc.get_recommendations("user-A", limit=2)
        self.assertEqual(res.route, "known_user")
        self.assertEqual(res.config_version, CFG.config_version)
        self.assertIsNone(res.intent_updated_at)
        self.assertEqual(len(res.items), 2)
        self.assertEqual(res.items[0].product_id, 102)  # best ALS score
        self.assertEqual(set(res.items[0].score_components), {"als", "session_intent", "popularity", "brand"})
        self.assertEqual(repo.calls.get("get_product", 0), 0)  # no per-item reads
        self.assertEqual(repo.calls.get("get_products_bulk"), 1)

    def test_session_intent_moves_the_category_up(self) -> None:
        svc, _ = self.service(windows=[window("user-A", "s1", "audio", 8.0, minutes_ago=1, processed_ago=2)])
        res = svc.get_recommendations("user-A", limit=3, user_session="s1")
        self.assertEqual(res.route, "known_user")
        self.assertEqual(res.items[0].product_id, 103)  # the audio candidate wins with a strong audio intent
        self.assertEqual(res.items[0].reason, "long_term_preference")  # ALS still contributes most for 103
        expanded = next(i for i in res.items if i.product_id == 104)  # added by candidate expansion (no ALS score)
        self.assertEqual(expanded.reason, "session_category_popular")
        self.assertEqual(expanded.score_components["als"], 0.0)
        self.assertEqual(res.intent_updated_at, NOW - timedelta(seconds=2))
        self.assertAlmostEqual(res.shares["audio"], 1.0)

    def test_unknown_user_with_intent_is_session_only(self) -> None:
        svc, _ = self.service(windows=[window("ghost", "s9", "phones", 4.0)])
        res = svc.get_recommendations("ghost", limit=5, user_session="s9")
        self.assertEqual(res.route, "session_only")
        self.assertEqual(res.items[0].category_key, "phones")  # expansion + popularity, no ALS
        self.assertEqual(res.items[0].score_components["als"], 0.0)

    def test_anonymous_and_unknown_user_are_global_popular(self) -> None:
        svc, _ = self.service()
        for key in ("", "anonymous", "none", None, "ghost"):
            res = svc.get_recommendations(key, limit=3)
            self.assertEqual(res.route, "global_popular")
            self.assertEqual(res.items[0].product_id, 101)  # highest popularity
            self.assertEqual(res.items[0].reason, "popular")

    def test_popularity_fallback_helper(self) -> None:
        _, repo = self.service()
        items = get_popularity_fallback(repo, CFG, limit=2, now=NOW)
        self.assertEqual([i.product_id for i in items], [101, 104])

    def test_brand_affinity_changes_the_score(self) -> None:
        plain, _ = self.service()
        liked, _ = self.service(brand={"user-A": {"apple": 1.0}})
        base = {i.product_id: i.score for i in plain.get_recommendations("user-A", limit=3).items}
        with_brand = {i.product_id: i.score for i in liked.get_recommendations("user-A", limit=3).items}
        self.assertGreater(with_brand[101], base[101])
        self.assertEqual(with_brand[102], base[102])

    def test_intent_result(self) -> None:
        svc, _ = self.service(windows=[window("user-A", "s1", "audio", 3.0), window("user-A", "s1", "phones", 1.0)])
        res = svc.get_intent("user-A", "s1")
        self.assertAlmostEqual(res.shares["audio"], 0.75)
        self.assertEqual(res.rows, 2)
        self.assertEqual(svc.get_intent("user-A", None).shares, {})


class GlobalPopularServiceTests(unittest.TestCase):
    """P4A-C1 / P4A-C4 at the service level."""

    def setUp(self) -> None:
        self.products = [product(1, "phones", "apple", 0.50, 5), product(2, "audio", "sony", 0.55, 6)]

    def service(self, brand=None):
        # user-B is known (has brand affinity) but has no ALS candidates
        repo = InMemoryServingRepository(products=self.products, brand_affinity=brand or {})
        return RecommenderService(repo, CFG, clock=lambda: NOW)

    def test_known_user_without_candidates_and_with_brand_shares(self) -> None:
        res = self.service({"user-B": {"apple": 1.0}}).get_recommendations("user-B", limit=2)
        self.assertEqual(res.route, "global_popular")
        self.assertEqual([i.product_id for i in res.items], [1, 2])  # brand share lifts the apple product
        self.assertEqual(res.items[0].score_components["brand"], 1.0)

    def test_known_user_without_candidates_and_without_brand_shares(self) -> None:
        res = self.service().get_recommendations("user-B", limit=2)
        self.assertEqual(res.route, "global_popular")
        self.assertEqual([i.product_id for i in res.items], [2, 1])  # popularity only

    def test_anonymous_user_ignores_brand_data(self) -> None:
        res = self.service({"anonymous": {"apple": 1.0}, "": {"apple": 1.0}}).get_recommendations("anonymous", limit=2)
        self.assertEqual([i.product_id for i in res.items], [2, 1])

    def test_intent_shares_are_computed_once_per_request(self) -> None:
        from unittest import mock

        from adaptive_recommender.common import scoring

        repo = InMemoryServingRepository(products=self.products, session_windows=[window("u", "s", "phones", 3.0)])
        svc = RecommenderService(repo, CFG, clock=lambda: NOW)
        with mock.patch.object(scoring, "intent_shares", wraps=scoring.intent_shares) as spy:
            res = svc.get_recommendations("u", limit=2, user_session="s")
        self.assertEqual(spy.call_count, 1)
        self.assertEqual(res.route, "session_only")


class _FakeRows(list):
    def one(self):
        return self[0] if self else None


class _FakeSession:
    def __init__(self, scan_rows) -> None:
        self.scan_rows = scan_rows
        self.executed: list[str] = []

    def execute(self, stmt, params=None):
        self.executed.append(stmt.cql)
        return iter(self.scan_rows)


class _FakeStmt:
    def __init__(self, cql: str) -> None:
        self.cql = cql
        self.fetch_size = None


class FakeCassandraRepo:
    """CassandraServingRepository.get_products without a cluster: only the Cassandra calls are replaced."""

    @staticmethod
    def build(global_ids, products, scan_rows):
        from adaptive_recommender.serving.repositories import CassandraServingRepository

        class Repo(CassandraServingRepository):
            def __init__(self) -> None:  # no connection
                self._popular = None
                self.global_source = None
                self._prepared = {}
                self._session = _FakeSession(scan_rows)

            def _ready(self) -> bool:
                return True

            def _stmt(self, cql):
                return _FakeStmt(cql)

            def get_category_popular(self, category_key, limit=20):
                self.requested_key = category_key
                return [CategoryProduct(category_key, i, pid, 0.0) for i, pid in enumerate(global_ids, start=1)]

            def get_products_bulk(self, product_ids):
                return {p.product_id: p for p in products if p.product_id in set(product_ids)}

        return Repo()


class GlobalPopularRepositoryTests(unittest.TestCase):
    """P4A-C2: precomputed ``__global__`` partition first, scan only as a fallback."""

    def test_reads_the_precomputed_partition_and_keeps_its_order(self) -> None:
        from adaptive_recommender.common.lake_rules import GLOBAL_CATEGORY_KEY

        products = [product(1, "a", "x", 0.2), product(2, "b", "y", 0.9), product(3, "c", "z", 0.5)]
        repo = FakeCassandraRepo.build([2, 3, 1, 99], products, scan_rows=[])  # 99: no product row -> skipped
        top = repo.get_products(10)
        self.assertEqual([p.product_id for p in top], [2, 3, 1])
        self.assertEqual(repo.requested_key, GLOBAL_CATEGORY_KEY)
        self.assertEqual(repo.global_source, "precomputed")
        self.assertEqual(repo._session.executed, [])  # no product_stats scan
        self.assertEqual([p.product_id for p in repo.get_products(2)], [2, 3])  # cached, limited

    def test_falls_back_to_the_scan_when_the_partition_is_empty(self) -> None:
        class Row:
            def __init__(self, pid, pop) -> None:
                self.product_id, self.category_id, self.category_code, self.category_key = pid, None, "c", "c"
                self.brand, self.event_count, self.unique_users, self.average_price = "b", 1, 1, 1.0
                self.popularity_score = pop

        repo = FakeCassandraRepo.build([], [], scan_rows=[Row(1, 0.1), Row(2, 0.8), Row(3, 0.4)])
        self.assertEqual([p.product_id for p in repo.get_products(3)], [2, 3, 1])
        self.assertEqual(repo.global_source, "scan")
        self.assertEqual(len(repo._session.executed), 1)


if __name__ == "__main__":
    unittest.main()
