"""P10-T1: Prometheus metrics of the API (``GET /metrics``).

One ``CollectorRegistry`` per app (tests create many apps in one process; the global registry would raise on duplicates).

* ``api_requests_total{method,route,status}`` and ``api_request_duration_seconds{method,route}`` (histogram): per ROUTE TEMPLATE
  (``/recommendations/{user_key}``), never per user id, so the label set stays small. Unmatched paths are ``unmatched``.
* ``api_recommendation_route_total{route}``: which serving route answered (known_user | session_only | global_popular);
  everything except ``known_user`` is a fallback.
* ``api_kafka_produce_failures_total{reason}``: POST /events not delivered to Kafka; ``timeout`` = the D-34 deadline fired,
  ``error`` = any other client or broker error (no producer configured included).
"""

from __future__ import annotations

from prometheus_client import CollectorRegistry, Counter, Histogram, generate_latest

CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"
# request latencies of this API range from a few ms (health) to the 2.3 s Kafka deadline
BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0)


class ApiMetrics:
    def __init__(self) -> None:
        self.registry = CollectorRegistry()
        self.requests = Counter("api_requests_total", "HTTP requests by route template and status", ["method", "route", "status"], registry=self.registry)
        self.latency = Histogram("api_request_duration_seconds", "HTTP request latency by route template", ["method", "route"],
                                 buckets=BUCKETS, registry=self.registry)
        self.reco_route = Counter("api_recommendation_route_total", "Recommendation responses by serving route", ["route"], registry=self.registry)
        self.kafka_failures = Counter("api_kafka_produce_failures_total", "POST /events not delivered to Kafka", ["reason"], registry=self.registry)

    def observe_request(self, method: str, route: str, status: int, seconds: float) -> None:
        self.requests.labels(method, route, str(status)).inc()
        self.latency.labels(method, route).observe(seconds)

    def render(self) -> bytes:
        return generate_latest(self.registry)
