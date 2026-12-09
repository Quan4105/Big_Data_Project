"""P10-T1: GET /metrics - request count and latency per route template, recommendation route counter, Kafka produce failures."""

import time
import unittest

from fastapi.testclient import TestClient

from adaptive_recommender.common.config import Settings
from adaptive_recommender.serving.repositories import Candidate, InMemoryServingRepository, ProductStat
from api.main import create_app
from tests.unit.test_api import HYP, FakeProducer, event_payload


def make_client(producer=None, settings=HYP):
    products = [ProductStat(product_id=1001, category_code="electronics.smartphone", brand="samsung", event_count=3, unique_users=2,
                            average_price=499.0, popularity_score=1.0)]
    repo = InMemoryServingRepository(candidates=[Candidate(user_id="user-1", rank=1, product_id=1001, als_score=0.9)], products=products, session_windows=[])
    app = create_app(repository=repo, kafka_producer=producer or FakeProducer(), settings=settings)
    return app, TestClient(app)


def sample(app, name, **labels):
    return app.state.metrics.registry.get_sample_value(name, labels) or 0.0


class MetricsTests(unittest.TestCase):
    def test_requests_are_counted_per_route_template_not_per_user(self):
        app, client = make_client()
        client.get("/health")
        client.get("/recommendations/user-1?limit=5")
        client.get("/recommendations/someone-else?limit=5")
        self.assertEqual(sample(app, "api_requests_total", method="GET", route="/health", status="200"), 1)
        self.assertEqual(sample(app, "api_requests_total", method="GET", route="/recommendations/{user_key}", status="200"), 2)
        self.assertEqual(sample(app, "api_request_duration_seconds_count", method="GET", route="/recommendations/{user_key}"), 2)
        self.assertNotIn("someone-else", client.get("/metrics").text)

    def test_status_codes_and_unmatched_paths(self):
        app, client = make_client()
        client.get("/recommendations/user-1?limit=0")  # 400
        client.get("/nope")
        self.assertEqual(sample(app, "api_requests_total", method="GET", route="/recommendations/{user_key}", status="400"), 1)
        self.assertEqual(sample(app, "api_requests_total", method="GET", route="unmatched", status="404"), 1)

    def test_recommendation_route_counter_separates_known_users_from_fallbacks(self):
        app, client = make_client()
        client.get("/recommendations/user-1")
        client.get("/recommendations/user-1")
        client.get("/recommendations/unknown-user")  # no candidates -> not known_user
        self.assertEqual(sample(app, "api_recommendation_route_total", route="known_user"), 2)
        fallbacks = sum(sample(app, "api_recommendation_route_total", route=r) for r in ("session_only", "global_popular"))
        self.assertEqual(fallbacks, 1)

    def test_accepted_events_do_not_count_as_kafka_failures(self):
        app, client = make_client()
        self.assertEqual(client.post("/events", json=event_payload()).status_code, 202)
        self.assertEqual(sample(app, "api_kafka_produce_failures_total", reason="error"), 0)
        self.assertEqual(sample(app, "api_requests_total", method="POST", route="/events", status="202"), 1)

    def test_kafka_errors_are_counted_as_error(self):
        app, client = make_client(FakeProducer(error=ConnectionError("broker down")))
        self.assertEqual(client.post("/events", json=event_payload()).status_code, 503)
        self.assertEqual(sample(app, "api_kafka_produce_failures_total", reason="error"), 1)
        self.assertEqual(sample(app, "api_requests_total", method="POST", route="/events", status="503"), 1)

    def test_the_d34_deadline_is_counted_as_timeout(self):
        class Slow:
            def send(self, *a, **k):
                time.sleep(2)

        with TestClient(create_app(repository=InMemoryServingRepository(candidates=[], products=[], session_windows=[]), kafka_producer=Slow(),
                                   settings=Settings(kafka_delivery_timeout_s=0.3, ranking_config_path="config/ranking.hypothesis.json"))) as client:
            app = client.app
            self.assertEqual(client.post("/events", json=event_payload()).status_code, 503)
            self.assertEqual(sample(app, "api_kafka_produce_failures_total", reason="timeout"), 1)
            self.assertEqual(sample(app, "api_kafka_produce_failures_total", reason="error"), 0)

    def test_scrape_is_prometheus_text_and_each_app_has_its_own_registry(self):
        app1, c1 = make_client()
        app2, c2 = make_client()
        c1.get("/health")
        resp = c1.get("/metrics")
        self.assertEqual(resp.status_code, 200)
        self.assertTrue(resp.headers["content-type"].startswith("text/plain"))
        for name in ("api_requests_total", "api_request_duration_seconds_bucket", "api_recommendation_route_total", "api_kafka_produce_failures_total"):
            self.assertIn(f"# TYPE {name.replace('_bucket', '')}", resp.text)
        self.assertEqual(sample(app2, "api_requests_total", method="GET", route="/health", status="200"), 0)


if __name__ == "__main__":
    unittest.main()
