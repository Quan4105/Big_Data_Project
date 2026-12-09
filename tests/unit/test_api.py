"""Unit and contract tests for the FastAPI endpoints (P4-T4). Kafka is replaced by a fake producer."""

import json
import tempfile
import unittest
from collections import namedtuple
from datetime import datetime, timedelta, timezone

from pathlib import Path

from fastapi.testclient import TestClient

from adaptive_recommender.serving.repositories import (
    Candidate,
    CategoryProduct,
    InMemoryServingRepository,
    ProductStat,
    SessionWindow,
    rank_categories,
)
from adaptive_recommender.common.config import Settings
from api.main import category_group, category_label, category_path, create_app, load_personas

# the API tests are written for the hypothesis weights; the serving default is config/ranking.json (D-30)
HYP = Settings(ranking_config_path="config/ranking.hypothesis.json")

Meta = namedtuple("Meta", "topic partition offset")


class FakeFuture:
    def __init__(self, meta=None, error=None) -> None:
        self.meta, self.error = meta, error

    def get(self, timeout=None):
        if self.error is not None:
            raise self.error
        self.timeout = timeout
        return self.meta


class FakeProducer:
    """Records what the API sends; ``error`` makes the delivery wait fail (broker down / timeout)."""

    def __init__(self, error: Exception | None = None) -> None:
        self.sent: list[tuple] = []
        self.error = error
        self.timeouts: list = []

    def send(self, topic, key=None, value=None):
        self.sent.append((topic, key, value))
        return FakeFuture(Meta(topic, 3, 41 + len(self.sent)), self.error)


def event_payload(**changes) -> dict:
    now = datetime.now(timezone.utc)
    payload = {
        "schema_version": 1, "event_id": "test-event-123", "event_time": now.isoformat(),
        "ingest_time": "2000-01-01T00:00:00+00:00",  # client value must be ignored
        "event_type": "view", "product_id": 1001, "category_id": 2053013555631882655,
        "category_code": "electronics.smartphone", "brand": "samsung", "price": 499.0,
        "user_id": "520088904", "user_session": "session-123", "event_source": "browser",
    }
    payload.update(changes)
    return payload


class ApiContractTests(unittest.TestCase):
    def setUp(self) -> None:
        self.products = [
            ProductStat(product_id=1001, category_code="electronics.smartphone", brand="samsung", event_count=3, unique_users=2, average_price=499.0, popularity_score=1.0),
            ProductStat(product_id=1002, category_code="electronics.smartphone", brand="apple", event_count=2, unique_users=2, average_price=799.0, popularity_score=0.67),
            ProductStat(product_id=1003, category_code="electronics.audio", brand="sony", event_count=1, unique_users=1, average_price=149.0, popularity_score=0.33),
        ]
        self.candidates = [
            Candidate(user_id="user-1", rank=1, product_id=1002, als_score=0.98),
            Candidate(user_id="user-1", rank=2, product_id=1001, als_score=0.85),
        ]
        now = datetime.now(timezone.utc)
        self.windows = [
            SessionWindow("user-1", "s1", "electronics.audio", now, 5.0, 2, now, now, now - timedelta(seconds=1)),
            SessionWindow("ghost", "s2", "electronics.audio", now, 5.0, 2, now, now, now - timedelta(seconds=1)),
        ]
        self.repo = InMemoryServingRepository(candidates=self.candidates, products=self.products,
                                              session_windows=self.windows)
        self.producer = FakeProducer()
        self.app = create_app(repository=self.repo, kafka_producer=self.producer, settings=HYP)
        self.client = TestClient(self.app)

    # ------------------------------------------------------------------ basics
    def test_health_endpoint_healthy(self) -> None:
        resp = self.client.get("/health")
        self.assertEqual(resp.status_code, 200)
        data = resp.json()
        self.assertEqual(data["status"], "ok")
        self.assertIn("storage", data)
        self.assertIn("timestamp", data)

    def test_products_endpoint_success_and_limit(self) -> None:
        resp = self.client.get("/products?limit=2")
        self.assertEqual(resp.status_code, 200)
        data = resp.json()
        self.assertEqual(data["count"], 2)
        self.assertEqual(data["products"][0]["product_id"], 1001)

    def test_products_endpoint_invalid_limit(self) -> None:
        resp = self.client.get("/products?limit=0")
        self.assertEqual(resp.status_code, 400)
        data = resp.json()
        self.assertEqual(data["code"], "INVALID_LIMIT")
        self.assertIn("fix", data)
        self.assertIn("request_id", data)

    # ------------------------------------------------------------------ POST /events
    def test_event_accepted_returns_kafka_coordinates_and_server_ingest_time(self) -> None:
        before = datetime.now(timezone.utc)
        resp = self.client.post("/events", json=event_payload())
        after = datetime.now(timezone.utc)
        self.assertEqual(resp.status_code, 202)
        data = resp.json()
        self.assertEqual(set(data), {"status", "event_id", "ingest_time", "topic", "partition", "offset"})
        self.assertEqual((data["status"], data["event_id"]), ("accepted", "test-event-123"))
        self.assertEqual((data["topic"], data["partition"], data["offset"]), ("ecommerce.live", 3, 42))
        ingest = datetime.fromisoformat(data["ingest_time"])
        self.assertTrue(before <= ingest <= after)  # set by the server, not the client's year-2000 value
        (topic, key, sent), = self.producer.sent
        self.assertEqual((topic, key), ("ecommerce.live", "520088904"))
        self.assertEqual(sent["ingest_time"], data["ingest_time"])

    def test_event_time_within_skew_tolerance_is_accepted(self) -> None:
        ahead = (datetime.now(timezone.utc) + timedelta(seconds=3)).isoformat()
        self.assertEqual(self.client.post("/events", json=event_payload(event_time=ahead)).status_code, 202)

    def test_event_time_10_seconds_ahead_is_rejected(self) -> None:
        ahead = (datetime.now(timezone.utc) + timedelta(seconds=10)).isoformat()
        resp = self.client.post("/events", json=event_payload(event_time=ahead))
        self.assertEqual(resp.status_code, 422)
        data = resp.json()
        self.assertEqual(data["code"], "VALIDATION_FAILED")
        self.assertEqual(data["errors"][0]["field"], "event_time")
        self.assertEqual(self.producer.sent, [])  # nothing reaches Kafka

    def test_missing_ingest_time_is_fine_because_the_server_sets_it(self) -> None:
        payload = event_payload()
        del payload["ingest_time"]
        self.assertEqual(self.client.post("/events", json=payload).status_code, 202)

    def test_invalid_event_is_422_with_stable_error_shape(self) -> None:
        now = datetime.now(timezone.utc).isoformat()
        payload = {"schema_version": 1, "event_time": now, "event_type": "invalid_type", "product_id": -5,
                   "price": -10.0, "event_source": "browser"}
        resp = self.client.post("/events", json=payload)
        self.assertEqual(resp.status_code, 422)
        data = resp.json()
        self.assertEqual(data["code"], "VALIDATION_FAILED")
        for field in ("message", "fix", "recovery", "request_id", "errors"):
            self.assertIn(field, data)

    def test_non_json_and_non_object_bodies_are_400(self) -> None:
        self.assertEqual(self.client.post("/events", content=b"{not json").status_code, 400)
        resp = self.client.post("/events", json=[1, 2])
        self.assertEqual((resp.status_code, resp.json()["code"]), (400, "INVALID_JSON"))

    def test_kafka_delivery_failure_is_503_and_nothing_is_written(self) -> None:
        for error in (TimeoutError("no ack in 2 s"), ConnectionError("broker down")):
            producer = FakeProducer(error=error)
            client = TestClient(create_app(repository=self.repo, kafka_producer=producer, settings=HYP))
            resp = client.post("/events", json=event_payload())
            self.assertEqual(resp.status_code, 503)
            data = resp.json()
            self.assertEqual(data["code"], "KAFKA_UNAVAILABLE")
            self.assertIn("request_id", data)
        self.assertEqual(self.repo.get_session_windows("520088904", "session-123"), [])  # no Cassandra-side write

    def test_a_slow_broker_is_503_within_the_delivery_deadline(self) -> None:
        """P8-R4: creating the producer or waiting for the ack must not hold the request longer than timeout + 0.3 s."""
        import time
        from adaptive_recommender.common.config import Settings

        class Slow:
            def send(self, *a, **k):
                time.sleep(3)

        settings = Settings(kafka_delivery_timeout_s=0.5)
        # the context manager keeps one event loop: closing a per-request loop would wait for the slow worker thread
        with TestClient(create_app(repository=self.repo, kafka_producer=Slow(), settings=settings)) as client:
            t0 = time.perf_counter()
            resp = client.post("/events", json=event_payload())
            elapsed = time.perf_counter() - t0
        self.assertLess(elapsed, 1.5)
        self.assertEqual((resp.status_code, resp.json()["code"]), (503, "KAFKA_UNAVAILABLE"))

    def test_no_producer_is_503_kafka_unavailable(self) -> None:
        from adaptive_recommender.common.config import Settings

        app = create_app(repository=self.repo, settings=Settings(api_produce_to_kafka=False))
        resp = TestClient(app).post("/events", json=event_payload())
        self.assertEqual((resp.status_code, resp.json()["code"]), (503, "KAFKA_UNAVAILABLE"))

    def test_the_api_never_writes_intent(self) -> None:
        self.client.post("/events", json=event_payload(user_id="user-1", user_session="s1"))
        self.assertEqual(len(self.repo.get_session_windows("user-1", "s1")), 1)  # still only the seeded row
        self.assertFalse(hasattr(self.repo, "record_session_intent"))

    # ------------------------------------------------------------------ GET /users/{user_key}/intent
    def test_intent_endpoint_returns_shares_and_update_time(self) -> None:
        resp = self.client.get("/users/user-1/intent?user_session=s1")
        self.assertEqual(resp.status_code, 200)
        data = resp.json()
        self.assertEqual(data["shares"], {"electronics.audio": 1.0})
        self.assertEqual(data["categories"], [{"category_key": "electronics.audio", "share": 1.0}])
        self.assertIsNotNone(data["intent_updated_at"])
        self.assertIn("config_version", data)

    def test_intent_endpoint_without_rows_or_session_is_empty(self) -> None:
        for url in ("/users/user-1/intent?user_session=unknown", "/users/user-1/intent"):
            data = self.client.get(url).json()
            self.assertEqual((data["shares"], data["intent_updated_at"]), ({}, None))

    # ------------------------------------------------------------------ GET /recommendations
    def test_recommendations_known_user(self) -> None:
        resp = self.client.get("/recommendations/user-1?limit=2")
        self.assertEqual(resp.status_code, 200)
        data = resp.json()
        self.assertEqual((data["user_id"], data["user_key"]), ("user-1", "user-1"))
        self.assertFalse(data["fallback"])
        self.assertEqual(data["route"], "known_user")
        self.assertEqual(data["count"], 2)
        self.assertEqual(data["recommendations"][0]["product_id"], 1002)
        self.assertEqual(data["recommendations"][0]["rank"], 1)
        self.assertEqual(data["recommendations"][0]["reason"], "long_term_preference")
        self.assertIn("config_version", data)
        self.assertIsNone(data["intent_updated_at"])  # no session given

    def test_recommendations_with_session_carry_intent_fields(self) -> None:
        data = self.client.get("/recommendations/user-1?limit=3&user_session=s1").json()
        self.assertEqual(data["route"], "known_user")
        self.assertIsNotNone(data["intent_updated_at"])
        self.assertEqual(data["intent_shares"], {"electronics.audio": 1.0})
        item = data["recommendations"][0]
        self.assertEqual(set(item["score_components"]), {"als", "session_intent", "popularity", "brand"})
        self.assertIn("reason", item)
        audio = next(i for i in data["recommendations"] if i["product_id"] == 1003)  # added by candidate expansion
        self.assertEqual(audio["score_components"]["als"], 0.0)
        self.assertEqual(audio["reason"], "session_category_popular")

    def test_recommendations_unknown_user_with_seeded_intent_is_session_only(self) -> None:
        data = self.client.get("/recommendations/ghost?limit=3&user_session=s2").json()
        self.assertEqual(data["route"], "session_only")
        self.assertTrue(data["fallback"])
        self.assertEqual(data["recommendations"][0]["product_id"], 1003)

    def test_recommendations_anonymous_and_unknown_user_are_global_popular(self) -> None:
        for user in ("anonymous", "unknown-user-999"):
            data = self.client.get(f"/recommendations/{user}?limit=2").json()
            self.assertEqual(data["route"], "global_popular")
            self.assertTrue(data["fallback"])
            self.assertEqual(data["recommendations"][0]["product_id"], 1001)  # most popular product
            self.assertEqual(data["recommendations"][0]["reason"], "popular")
            self.assertIsNone(data["intent_updated_at"])

    def test_intent_updated_at_always_carries_a_utc_offset(self) -> None:
        # Cassandra hands back naive UTC datetimes; the API must add the offset or a browser reads them as local time.
        naive = datetime(2026, 12, 1, 5, 38, 25, 123000)
        windows = [SessionWindow("naive-user", "s", "electronics.audio", naive, 5.0, 2, naive, naive, naive)]
        repo = InMemoryServingRepository(candidates=self.candidates, products=self.products, session_windows=windows)
        client = TestClient(create_app(repository=repo, kafka_producer=self.producer, settings=HYP))
        rec = client.get("/recommendations/naive-user?user_session=s").json()
        intent = client.get("/users/naive-user/intent?user_session=s").json()
        for value in (rec["intent_updated_at"], intent["intent_updated_at"]):
            self.assertTrue(value.endswith("+00:00"), value)
            self.assertEqual(datetime.fromisoformat(value), datetime(2026, 12, 1, 5, 38, 25, 123000, tzinfo=timezone.utc))
        self.assertIsNone(self.client.get("/recommendations/user-1").json()["intent_updated_at"])

    def test_recommendations_invalid_limit(self) -> None:
        resp = self.client.get("/recommendations/user-1?limit=-1")
        self.assertEqual(resp.status_code, 400)
        self.assertEqual(resp.json()["code"], "INVALID_LIMIT")


class CategoryPickerTests(unittest.TestCase):
    """P12.6: GET /categories, GET /products?category_key=..., GET /personas."""

    def setUp(self) -> None:
        products = [
            ProductStat(1001, "electronics.smartphone", "samsung", 30, 9, 499.0, 1.0, category_key="electronics.smartphone"),
            ProductStat(1002, "electronics.smartphone", "apple", 20, 7, 799.0, 0.7, category_key="electronics.smartphone"),
            ProductStat(2001, "appliances.kitchen.hob", "bosch", 25, 5, 300.0, 0.8, category_key="appliances.kitchen.hob"),
            ProductStat(3001, None, "generic", 4, 2, 10.0, 0.1, category_id=2053013555631887123, category_key="cid:2053013555631887123"),
        ]
        category_popular = {
            "appliances.kitchen.hob": [CategoryProduct("appliances.kitchen.hob", 1, 2001, 0.8),
                                       CategoryProduct("appliances.kitchen.hob", 2, 9999, 0.1)],  # 9999 not in product_stats
            "electronics.smartphone": [CategoryProduct("electronics.smartphone", 1, 1002, 0.9),
                                       CategoryProduct("electronics.smartphone", 2, 1001, 0.8)],
        }
        self.repo = InMemoryServingRepository(products=products, category_popular=category_popular)
        self.client = TestClient(create_app(repository=self.repo, kafka_producer=FakeProducer(), settings=HYP))

    def test_categories_ranked_by_events_with_readable_labels(self) -> None:
        resp = self.client.get("/categories?limit=8")
        self.assertEqual(resp.status_code, 200)
        data = resp.json()
        self.assertEqual([c["category_key"] for c in data["categories"]],
                         ["electronics.smartphone", "appliances.kitchen.hob", "cid:2053013555631887123"])
        self.assertEqual(data["categories"][0]["event_count"], 50)
        self.assertEqual(data["categories"][0]["product_count"], 2)
        self.assertEqual(data["categories"][2]["label"], "Category ...7123")
        self.assertEqual(data["count"], 3)

    def test_categories_limit(self) -> None:
        self.assertEqual(self.client.get("/categories?limit=1").json()["count"], 1)
        for bad in ("0", "51", "-3"):
            resp = self.client.get(f"/categories?limit={bad}")
            self.assertEqual(resp.status_code, 400)
            self.assertEqual(resp.json()["code"], "INVALID_LIMIT")
        self.assertEqual(self.client.get("/categories?limit=x").status_code, 422)

    def test_products_by_category_follow_category_popularity_rank(self) -> None:
        resp = self.client.get("/products?category_key=electronics.smartphone&limit=20")
        self.assertEqual(resp.status_code, 200)
        data = resp.json()
        self.assertEqual([p["product_id"] for p in data["products"]], [1002, 1001])  # rank order, not popularity_score
        self.assertEqual(data["category_key"], "electronics.smartphone")
        self.assertEqual(set(data["products"][0]), {"product_id", "category_code", "category_key", "brand", "event_count",
                                                    "unique_users", "average_price", "popularity_score"})

    def test_products_by_category_skips_unknown_products_and_honours_limit(self) -> None:
        data = self.client.get("/products?category_key=appliances.kitchen.hob").json()
        self.assertEqual([p["product_id"] for p in data["products"]], [2001])
        data = self.client.get("/products?category_key=electronics.smartphone&limit=1").json()
        self.assertEqual([p["product_id"] for p in data["products"]], [1002])

    def test_products_unknown_category_is_empty_not_an_error(self) -> None:
        resp = self.client.get("/products?category_key=no.such.category")
        self.assertEqual(resp.status_code, 200)
        self.assertEqual(resp.json()["products"], [])
        self.assertEqual(resp.json()["count"], 0)

    def test_products_invalid_category_key_and_limit(self) -> None:
        for bad in ("", "%20", "__global__", "x" * 201):
            resp = self.client.get(f"/products?category_key={bad}")
            self.assertEqual(resp.status_code, 400, bad[:20])
            self.assertEqual(resp.json()["code"], "INVALID_CATEGORY_KEY")
        resp = self.client.get("/products?category_key=electronics.smartphone&limit=0")
        self.assertEqual(resp.status_code, 400)
        self.assertEqual(resp.json()["code"], "INVALID_LIMIT")

    def test_products_without_parameters_unchanged(self) -> None:
        data = self.client.get("/products?limit=2").json()
        self.assertEqual(set(data), {"products", "count"})
        self.assertEqual([p["product_id"] for p in data["products"]], [1001, 2001])  # global popularity order

    def test_categories_and_products_report_storage_down(self) -> None:
        self.repo.is_healthy = lambda: (False, "down")
        self.assertEqual(self.client.get("/categories").status_code, 503)
        self.assertEqual(self.client.get("/products?category_key=electronics.smartphone").status_code, 503)

    def test_personas_from_config_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "personas.json"
            path.write_text(json.dumps({"personas": [
                {"user_id": "251924925", "label": "251924925 · kitchen hob", "favorite_category_key": "appliances.kitchen.hob",
                 "october_events": 10}]}), encoding="utf-8")
            client = TestClient(create_app(repository=self.repo, kafka_producer=FakeProducer(),
                                           settings=Settings(ranking_config_path=HYP.ranking_config_path,
                                                             demo_personas_path=str(path))))
            data = client.get("/personas").json()
        self.assertEqual([p["user_id"] for p in data["personas"]], ["251924925", "anonymous"])
        self.assertEqual(data["personas"][0]["favorite_category_key"], "appliances.kitchen.hob")
        self.assertNotIn("october_events", data["personas"][0])

    def test_personas_missing_file_and_fixture_keyspace(self) -> None:
        client = TestClient(create_app(repository=self.repo, kafka_producer=FakeProducer(),
                                       settings=Settings(ranking_config_path=HYP.ranking_config_path,
                                                         demo_personas_path="does/not/exist.json")))
        self.assertEqual([p["user_id"] for p in client.get("/personas").json()["personas"]], ["anonymous"])
        self.assertEqual([p["user_id"] for p in load_personas(HYP, "ecommerce_fixture")["personas"]],
                         ["user-1", "user-2", "user-3", "anonymous"])

    def test_category_label(self) -> None:
        self.assertEqual(category_label("electronics.audio", "electronics.audio"), "electronics.audio")
        self.assertEqual(category_label("cid:2053013555631882655", None), "Category ...2655")


class AllCategoriesTests(unittest.TestCase):
    """P12.7: GET /categories?all=true for the category selector."""

    def setUp(self) -> None:
        products = [
            ProductStat(1001, "electronics.smartphone", "samsung", 30, 9, 499.0, 1.0, category_key="electronics.smartphone"),
            ProductStat(1002, "electronics.smartphone", "apple", 20, 7, 799.0, 0.7, category_key="electronics.smartphone"),
            ProductStat(2001, "furniture.living_room.sofa", None, 25, 5, 300.0, 0.8, category_key="furniture.living_room.sofa"),
            ProductStat(3001, None, "cordiant", 4, 2, 10.0, 0.1, category_key="cid:2053013553559896355"),
            ProductStat(3002, None, None, 90, 2, 10.0, 0.9, category_key="cid:2053013555631880001"),
            ProductStat(4001, "apparel.shoes.keds", "nike", 2, 1, 50.0, 0.05, category_key="apparel.shoes.keds"),
        ]
        category_popular = {  # one partition without product_stats rows, and the global list (never a category)
            "appliances.kitchen.hob": [CategoryProduct("appliances.kitchen.hob", 1, 9999, 0.1)],
            "__global__": [CategoryProduct("__global__", 1, 3002, 0.9)],
        }
        self.repo = InMemoryServingRepository(products=products, category_popular=category_popular)
        self.client = TestClient(create_app(repository=self.repo, kafka_producer=FakeProducer(), settings=HYP))

    def test_all_keys_returned_without_global(self) -> None:
        data = self.client.get("/categories?all=true").json()
        keys = {c["category_key"] for c in data["categories"]}
        self.assertEqual(keys, {"electronics.smartphone", "furniture.living_room.sofa", "cid:2053013553559896355",
                                "cid:2053013555631880001", "apparel.shoes.keds", "appliances.kitchen.hob"})
        self.assertEqual(data["count"], 6)
        self.assertTrue(data["all"])
        self.assertEqual(set(data["categories"][0]), {"category_key", "label", "group", "product_count", "event_count"})

    def test_labels_groups_and_counts(self) -> None:
        by_key = {c["category_key"]: c for c in self.client.get("/categories?all=true").json()["categories"]}
        self.assertEqual(by_key["furniture.living_room.sofa"]["label"], "Furniture › Living room › Sofa")
        self.assertEqual(by_key["furniture.living_room.sofa"]["group"], "Furniture")
        self.assertEqual(by_key["electronics.smartphone"]["product_count"], 2)
        self.assertEqual(by_key["electronics.smartphone"]["event_count"], 50)
        self.assertEqual(by_key["appliances.kitchen.hob"]["product_count"], 0)  # partition without product_stats rows
        self.assertEqual(by_key["cid:2053013553559896355"]["label"], "Unnamed category …6355")
        self.assertEqual(by_key["cid:2053013553559896355"]["group"], "Unnamed")

    def test_sorted_alphabetically_unnamed_last(self) -> None:
        labels = [c["label"] for c in self.client.get("/categories?all=true").json()["categories"]]
        self.assertEqual(labels, ["Apparel › Shoes › Keds", "Appliances › Kitchen › Hob",
                                  "Electronics › Smartphone", "Furniture › Living room › Sofa",
                                  "Unnamed category …0001", "Unnamed category …6355"])

    def test_all_ignores_limit_and_default_is_unchanged(self) -> None:
        self.assertEqual(self.client.get("/categories?all=true&limit=500").json()["count"], 6)
        data = self.client.get("/categories?limit=2").json()
        self.assertEqual(set(data), {"categories", "count"})
        self.assertEqual([c["category_key"] for c in data["categories"]], ["cid:2053013555631880001", "electronics.smartphone"])
        self.assertEqual(data["categories"][0]["label"], "Category ...0001")  # P12.6 label kept for compatibility
        self.assertEqual(self.client.get("/categories?all=false&limit=51").status_code, 400)

    def test_all_reports_storage_down(self) -> None:
        self.repo.is_healthy = lambda: (False, "down")
        self.assertEqual(self.client.get("/categories?all=true").status_code, 503)

    def test_category_path_and_group(self) -> None:
        self.assertEqual(category_path("electronics.smartphone"), "Electronics › Smartphone")
        self.assertEqual(category_path("cid:2053013553559896355", None), "Unnamed category …6355")
        self.assertEqual(category_path("cid:1", "kids.toys"), "Kids › Toys")
        self.assertEqual(category_group("appliances.kitchen.hob"), "Appliances")
        self.assertEqual(category_group("cid:2053013553559896355"), "Unnamed")


class RankCategoriesTests(unittest.TestCase):
    def test_sum_of_events_per_key_ties_by_key(self) -> None:
        products = [ProductStat(1, "a.x", None, 5, 1, None, category_key="a.x"),
                    ProductStat(2, "b.y", None, 3, 1, None, category_key="b.y"),
                    ProductStat(3, "b.y", None, 2, 1, None, category_key="b.y"),
                    ProductStat(4, None, None, 9, 1, None)]  # no key: skipped
        ranked = rank_categories(products, 5)
        self.assertEqual([(c.category_key, c.event_count, c.product_count) for c in ranked], [("a.x", 5, 1), ("b.y", 5, 2)])
        self.assertEqual(len(rank_categories(products, 1)), 1)


if __name__ == "__main__":
    unittest.main()
