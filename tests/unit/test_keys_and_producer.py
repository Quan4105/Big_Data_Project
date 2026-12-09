"""P4-C1 (lazy Kafka producer) and P4-C2 (one Kafka key rule for API and replay producer) tests."""

import unittest
from datetime import datetime, timezone

from fastapi.testclient import TestClient

from adaptive_recommender.common import keys
from adaptive_recommender.serving.repositories import InMemoryServingRepository
from api.main import create_app
from tests.unit.test_api import FakeProducer, event_payload


class KeyRuleTests(unittest.TestCase):
    def test_user_key_rule(self) -> None:
        self.assertEqual(keys.user_key_of("42", "s1"), "42")
        self.assertEqual(keys.user_key_of(None, "s1"), "anon:s1")
        self.assertEqual(keys.user_key_of("", "s1"), "anon:s1")
        self.assertIsNone(keys.user_key_of(None, None))
        self.assertIsNone(keys.user_key_of("", ""))

    def test_category_and_session_keys(self) -> None:
        self.assertEqual(keys.category_key_of("a.b", 7), "a.b")
        self.assertEqual(keys.category_key_of(None, 7), "cid:7")
        self.assertEqual(keys.category_key_of("", 7), "cid:7")
        self.assertIsNone(keys.category_key_of(None, None))
        self.assertEqual(keys.session_key_of(None), keys.UNKNOWN_SESSION)
        self.assertEqual(keys.session_key_of("s"), "s")

    def test_replay_producer_uses_the_same_function_as_the_api(self) -> None:
        import api.main
        from adaptive_recommender.streaming import replay_producer

        self.assertIs(replay_producer.kafka_key_of, keys.kafka_key_of)
        self.assertIs(api.main.kafka_key_of, keys.kafka_key_of)


class ApiKafkaKeyTests(unittest.TestCase):
    def post(self, **changes):
        producer = FakeProducer()
        client = TestClient(create_app(repository=InMemoryServingRepository(), kafka_producer=producer))
        resp = client.post("/events", json=event_payload(**changes))
        self.assertEqual(resp.status_code, 202, resp.text)
        return producer.sent[0][1]

    def test_known_user_key_is_the_user_id(self) -> None:
        self.assertEqual(self.post(user_id="520088904", user_session="s1"), "520088904")

    def test_anonymous_key_is_anon_plus_session_not_the_product(self) -> None:
        self.assertEqual(self.post(user_id=None, user_session="sess-9", product_id=1001), "anon:sess-9")
        self.assertEqual(self.post(user_id=None, user_session="sess-9", product_id=2002), "anon:sess-9")

    def test_no_user_and_no_session_has_no_key(self) -> None:
        self.assertIsNone(self.post(user_id=None, user_session=None))


class LazyProducerTests(unittest.TestCase):
    """The API started before Kafka recovers without a restart."""

    def client(self, factory) -> TestClient:
        return TestClient(create_app(repository=InMemoryServingRepository(), producer_factory=factory))

    def test_creation_failure_then_recovery(self) -> None:
        calls = []

        def factory():
            calls.append(1)
            if len(calls) < 3:
                raise ConnectionError("NoBrokersAvailable")
            return FakeProducer()

        client = self.client(factory)
        self.assertEqual(len(calls), 0)  # nothing is created at start-up
        for _ in range(2):
            resp = client.post("/events", json=event_payload())
            self.assertEqual((resp.status_code, resp.json()["code"]), (503, "KAFKA_UNAVAILABLE"))
        resp = client.post("/events", json=event_payload())
        self.assertEqual(resp.status_code, 202)  # Kafka is back: same API process
        self.assertEqual(client.post("/events", json=event_payload()).status_code, 202)
        self.assertEqual(len(calls), 3)  # the working producer is reused, not rebuilt

    def test_send_failure_drops_the_producer_and_the_next_request_rebuilds_it(self) -> None:
        made = []

        def factory():
            producer = FakeProducer(error=TimeoutError("no ack") if not made else None)
            made.append(producer)
            return producer

        client = self.client(factory)
        self.assertEqual(client.post("/events", json=event_payload()).status_code, 503)
        self.assertEqual(client.post("/events", json=event_payload()).status_code, 202)
        self.assertEqual(len(made), 2)

    def test_start_up_does_not_need_kafka(self) -> None:
        def factory():
            raise AssertionError("must not be called at start-up")

        create_app(repository=InMemoryServingRepository(), producer_factory=factory)
        self.assertTrue(datetime.now(timezone.utc))


if __name__ == "__main__":
    unittest.main()
