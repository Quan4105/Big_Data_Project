"""FastAPI HTTP service for serving recommendations and accepting events."""

from __future__ import annotations

import asyncio
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fastapi import FastAPI, HTTPException, Query, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response
from starlette.concurrency import run_in_threadpool

from api.metrics import CONTENT_TYPE, ApiMetrics

from adaptive_recommender.common.config import FIXTURE_KEYSPACE, Settings
from adaptive_recommender.common.keys import kafka_key_of
from adaptive_recommender.common.lake_rules import GLOBAL_CATEGORY_KEY
from adaptive_recommender.common.scoring import load_ranking_config
from adaptive_recommender.common.validation import validate_event
from adaptive_recommender.serving.repositories import (
    BaseServingRepository,
    CassandraServingRepository,
    InMemoryServingRepository,
    ParquetServingRepository,
    resolve_serving_repository,
)
from adaptive_recommender.serving.reranker import RecommenderService


def create_error_response(
    status_code: int,
    code: str,
    message: str,
    fix: str = "Check request parameters and try again",
    recovery: str = "Contact system operator or verify service health",
    request_id: str | None = None,
    extra: dict[str, Any] | None = None,
) -> JSONResponse:
    content: dict[str, Any] = {
        "code": code,
        "message": message,
        "fix": fix,
        "recovery": recovery,
        "request_id": request_id or str(uuid.uuid4()),
    }
    if extra:
        content.update(extra)
    return JSONResponse(status_code=status_code, content=content)


def iso_utc(ts: datetime | None) -> str | None:
    """ISO-8601 with an explicit UTC offset. Cassandra returns naive UTC datetimes; without the offset a browser
    parses the string as local time (hours off), which broke the UI's 'intent updated after my click' comparison."""
    if ts is None:
        return None
    return (ts.replace(tzinfo=timezone.utc) if ts.tzinfo is None else ts.astimezone(timezone.utc)).isoformat()


MAX_CATEGORY_KEY_LENGTH = 200
FIXTURE_PERSONAS = [  # fixture keyspace users (scripts/seed_cassandra.py); on the lake keyspace they have no candidates
    {"user_id": "user-1", "label": "user-1 · Existing profile", "favorite_category_key": None},
    {"user_id": "user-2", "label": "user-2 · Existing profile", "favorite_category_key": None},
    {"user_id": "user-3", "label": "user-3 · Existing profile", "favorite_category_key": None},
]
ANONYMOUS_PERSONA = {"user_id": "anonymous", "label": "anonymous · Cold start", "favorite_category_key": None}


def category_label(category_key: str, category_code: str | None) -> str:
    """Readable chip label: the category_code, or "Category ...<last 4 digits>" for a ``cid:<id>`` key (D-05)."""
    if category_code:
        return category_code
    if category_key.startswith("cid:"):
        return f"Category ...{category_key[4:][-4:]}"
    return category_key


UNNAMED_GROUP = "Unnamed"
PATH_SEPARATOR = " › "  # " › "


def _readable_segment(segment: str) -> str:
    text = segment.replace("_", " ").strip()
    return text[:1].upper() + text[1:]


def category_path(category_key: str, category_code: str | None = None) -> str:
    """P12.7 readable label: ``furniture.living_room.sofa`` -> ``Furniture › Living room › Sofa``;
    a ``cid:<id>`` key without category_code -> ``Unnamed category …<last 4 digits>``."""
    code = category_code or ("" if category_key.startswith("cid:") else category_key)
    if not code:
        return f"Unnamed category …{category_key[4:][-4:]}"
    return PATH_SEPARATOR.join(_readable_segment(s) for s in code.split(".") if s)


def category_group(category_key: str, category_code: str | None = None) -> str:
    """Top-level group of a category (readable first segment), ``Unnamed`` for ``cid:`` keys."""
    code = category_code or ("" if category_key.startswith("cid:") else category_key)
    return _readable_segment(code.split(".")[0]) if code else UNNAMED_GROUP


def selector_order(entry: dict[str, Any]) -> tuple:
    """Alphabetical by group and label (case-insensitive), the ``Unnamed`` group last, ties by key."""
    return (entry["group"] == UNNAMED_GROUP, entry["group"].lower(), entry["label"].lower(), entry["category_key"])


def load_personas(settings: Settings, keyspace: str | None) -> dict[str, Any]:
    """Demo personas for the UI (P12.6): the selected dataset users on the lake keyspace
    (``config/demo_personas.json``, written by ``scripts/select_personas.py``), the fixture users on the fixture keyspace."""
    import json

    if keyspace == FIXTURE_KEYSPACE:
        return {"source": "fixture", "personas": [*FIXTURE_PERSONAS, ANONYMOUS_PERSONA]}
    try:
        doc = json.loads(Path(settings.demo_personas_path).read_text(encoding="utf-8"))
        personas = [{k: p.get(k) for k in ("user_id", "label", "favorite_category_key")} for p in doc["personas"]]
        if not any(p["user_id"] == "anonymous" for p in personas):
            personas.append(ANONYMOUS_PERSONA)
        return {"source": settings.demo_personas_path, "personas": personas}
    except (OSError, ValueError, KeyError, TypeError):
        return {"source": "default", "personas": [ANONYMOUS_PERSONA]}


def product_dict(p: Any) -> dict[str, Any]:
    return {
        "product_id": p.product_id,
        "category_code": p.category_code,
        "category_key": p.category_key,
        "brand": p.brand,
        "event_count": p.event_count,
        "unique_users": p.unique_users,
        "average_price": p.average_price,
        "popularity_score": p.popularity_score,
    }


def deliver(producer: Any, topic: str, key: str | None, value: dict[str, Any], timeout_s: float) -> Any:
    """Send one event and wait for the broker acknowledgement (RecordMetadata with topic/partition/offset)."""
    return producer.send(topic, key=key, value=value).get(timeout=timeout_s)


def make_kafka_producer(settings: Settings) -> Any:
    import json

    from kafka import KafkaProducer

    wait_ms = int(settings.kafka_delivery_timeout_s * 1000)
    return KafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_list,
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
        retries=2,
        request_timeout_ms=wait_ms,
        max_block_ms=wait_ms,  # short: a down broker must not hold a request for long
        api_version_auto_timeout_ms=wait_ms,
    )


class ProducerHolder:
    """Creates the Kafka producer on first use; after any creation or send failure the producer is dropped so the
    next request builds a new one (P4-C1)."""

    def __init__(self, factory: Any) -> None:
        self._factory = factory
        self._producer: Any = None
        self._lock = threading.Lock()

    def _get(self) -> Any:
        with self._lock:
            if self._producer is None:
                self._producer = self._factory()
            return self._producer

    def _drop(self) -> None:
        with self._lock:
            producer, self._producer = self._producer, None
        try:
            if producer is not None and hasattr(producer, "close"):
                producer.close(timeout=1)
        except Exception:  # noqa: BLE001 - best effort
            pass

    def send(self, topic: str, key: str | None, value: dict[str, Any], timeout_s: float) -> Any:
        try:
            return deliver(self._get(), topic, key, value, timeout_s)
        except Exception:
            self._drop()
            raise


def kafka_unavailable(request: Request, detail: str) -> JSONResponse:
    return create_error_response(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        code="KAFKA_UNAVAILABLE",
        message=f"Event could not be delivered to Kafka: {detail}",
        fix="Retry the request; the event was NOT accepted and nothing was stored",
        recovery="Check the Kafka broker with `python scripts/tasks.py up` / `docker compose ps`",
        request_id=request.state.request_id,
    )


def create_app(
    repository: BaseServingRepository | None = None,
    kafka_producer: Any | None = None,
    settings: Settings | None = None,
    producer_factory: Any | None = None,
) -> FastAPI:
    settings = settings or Settings.from_env()
    app = FastAPI(
        title="Adaptive Session-Aware Recommender API",
        version="0.1.0",
        description="Serving API exposing ALS candidates, real-time re-ranking, and cold-start fallbacks.",
    )

    repo = repository or resolve_serving_repository(
        data_dir=Path(settings.data_dir),
        cassandra_host=settings.cassandra_host,
        cassandra_port=settings.cassandra_port,
    )
    ranking_config = load_ranking_config(settings.ranking_config_path)  # read once at startup (P4-T3)
    recommender = RecommenderService(repository=repo, config=ranking_config)
    app.state.repo = repo
    app.state.recommender = recommender
    app.state.settings = settings

    # P4-C1: the producer is created lazily and again after any failure, so an API started before Kafka recovers
    # without a restart. ``kafka_producer`` (tests) and ``producer_factory`` replace the real KafkaProducer.
    if producer_factory is None:
        if kafka_producer is not None:
            producer_factory = lambda: kafka_producer  # noqa: E731
        elif settings.api_produce_to_kafka:
            producer_factory = lambda: make_kafka_producer(settings)  # noqa: E731
        else:
            def producer_factory() -> Any:
                raise RuntimeError("no Kafka producer is configured (set API_PRODUCE_TO_KAFKA=true)")
    app.state.producer_holder = ProducerHolder(producer_factory)

    @app.exception_handler(RequestValidationError)
    async def validation_exception_handler(request: Request, exc: RequestValidationError) -> JSONResponse:
        req_id = getattr(request.state, "request_id", str(uuid.uuid4()))
        return create_error_response(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            code="REQUEST_VALIDATION_ERROR",
            message="Request body or query parameter failed validation",
            fix="Correct the payload schema or parameter types",
            recovery="Review the API documentation at /docs",
            request_id=req_id,
            extra={"errors": exc.errors()},
        )

    @app.exception_handler(HTTPException)
    async def http_exception_handler(request: Request, exc: HTTPException) -> JSONResponse:
        req_id = getattr(request.state, "request_id", str(uuid.uuid4()))
        code = "HTTP_ERROR"
        if exc.status_code == 400:
            code = "BAD_REQUEST"
        elif exc.status_code == 404:
            code = "NOT_FOUND"
        elif exc.status_code == 503:
            code = "SERVICE_UNAVAILABLE"
        return create_error_response(
            status_code=exc.status_code,
            code=code,
            message=str(exc.detail),
            request_id=req_id,
        )

    app.state.metrics = ApiMetrics()

    @app.middleware("http")
    async def add_request_id(request: Request, call_next: Any) -> Any:
        req_id = request.headers.get("X-Request-ID", str(uuid.uuid4()))
        request.state.request_id = req_id
        t0 = time.perf_counter()
        status_code = 500
        try:
            response = await call_next(request)
            status_code = response.status_code
        finally:  # P10-T1: count and time every request, also the ones that end in an unhandled error (500)
            route = getattr(request.scope.get("route"), "path", None) or "unmatched"  # template, never the user id
            app.state.metrics.observe_request(request.method, route, status_code, time.perf_counter() - t0)
        response.headers["X-Request-ID"] = req_id
        return response

    @app.get("/metrics", include_in_schema=False)
    def metrics() -> Any:
        return Response(content=app.state.metrics.render(), media_type=CONTENT_TYPE)

    @app.get("/health", status_code=status.HTTP_200_OK)
    def health_check(request: Request) -> Any:
        is_healthy, message = app.state.repo.is_healthy()
        if not is_healthy:
            return create_error_response(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                code="STORAGE_UNAVAILABLE",
                message=f"Serving storage is unavailable: {message}",
                fix="Run `make batch-sample` to generate gold candidate artifacts",
                recovery="Check file permissions and data/generated directory",
                request_id=request.state.request_id,
            )
        return {
            "status": "ok",
            "version": "0.1.0",
            "storage": message,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }

    @app.get("/personas", status_code=status.HTTP_200_OK)
    def list_personas() -> Any:
        return load_personas(settings, getattr(app.state.repo, "keyspace", None))

    @app.get("/categories", status_code=status.HTTP_200_OK)
    def list_categories(request: Request, limit: int = Query(default=8),
                        all_categories: bool = Query(default=False, alias="all")) -> Any:
        if not all_categories and (limit <= 0 or limit > 50):
            return create_error_response(
                status_code=status.HTTP_400_BAD_REQUEST,
                code="INVALID_LIMIT",
                message="Limit must be a positive integer between 1 and 50",
                fix="Provide ?limit=8 with a positive number",
                recovery="Omit limit parameter to use default 8",
                request_id=request.state.request_id,
            )
        is_healthy, message = app.state.repo.is_healthy()
        if not is_healthy:
            return create_error_response(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                code="STORAGE_UNAVAILABLE",
                message=f"Serving storage is unavailable: {message}",
                recovery="Check storage health at /health",
                request_id=request.state.request_id,
            )
        if all_categories:
            # P12.7 category selector: every key with rows in category_popularity, sorted for the drop-down
            entries = sorted(({"category_key": c.category_key, "label": category_path(c.category_key, c.category_code),
                               "group": category_group(c.category_key, c.category_code),
                               "product_count": c.product_count, "event_count": c.event_count}
                              for c in app.state.repo.get_all_categories()), key=selector_order)
            return {"categories": entries, "count": len(entries), "all": True}
        categories = app.state.repo.get_top_categories(limit=limit)
        return {
            "categories": [
                {"category_key": c.category_key, "label": category_label(c.category_key, c.category_code),
                 "event_count": c.event_count, "product_count": c.product_count}
                for c in categories
            ],
            "count": len(categories),
        }

    @app.get("/products", status_code=status.HTTP_200_OK)
    def list_products(request: Request, limit: int = Query(default=20),
                      category_key: str | None = Query(default=None)) -> Any:
        if limit <= 0 or limit > 1000:
            return create_error_response(
                status_code=status.HTTP_400_BAD_REQUEST,
                code="INVALID_LIMIT",
                message="Limit must be a positive integer between 1 and 1000",
                fix="Provide ?limit=20 with a positive number",
                recovery="Omit limit parameter to use default 20",
                request_id=request.state.request_id,
            )

        is_healthy, message = app.state.repo.is_healthy()
        if not is_healthy:
            return create_error_response(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                code="STORAGE_UNAVAILABLE",
                message=f"Serving storage is unavailable: {message}",
                fix="Run `make batch-sample` to populate product data",
                recovery="Check storage health at /health",
                request_id=request.state.request_id,
            )

        if category_key is not None:
            key = category_key.strip()
            if not key or len(key) > MAX_CATEGORY_KEY_LENGTH or key == GLOBAL_CATEGORY_KEY:
                return create_error_response(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    code="INVALID_CATEGORY_KEY",
                    message=f"category_key must be a non-empty category key of at most {MAX_CATEGORY_KEY_LENGTH} "
                            "characters (a category_code or cid:<id>)",
                    fix="Pick a key from GET /categories, e.g. ?category_key=electronics.smartphone",
                    recovery="Omit category_key to get the globally most popular products",
                    request_id=request.state.request_id,
                )
            # category_popularity is ordered by rank; an unknown key simply has no partition -> empty list
            ranked = app.state.repo.get_category_popular(key, limit=limit)
            bulk = app.state.repo.get_products_bulk(c.product_id for c in ranked)
            products = [bulk[c.product_id] for c in ranked if c.product_id in bulk]
            return {"products": [product_dict(p) for p in products], "count": len(products), "category_key": key}

        products = app.state.repo.get_products(limit=limit)
        return {
            "products": [product_dict(p) for p in products],
            "count": len(products),
        }

    @app.post("/events", status_code=status.HTTP_202_ACCEPTED)
    async def receive_event(request: Request) -> Any:
        try:
            payload = await request.json()
        except Exception:
            return create_error_response(
                status_code=status.HTTP_400_BAD_REQUEST,
                code="INVALID_JSON",
                message="Request body must be valid JSON",
                fix="Send a well-formed JSON object",
                recovery="Verify JSON quotes and syntax",
                request_id=request.state.request_id,
            )

        if not isinstance(payload, dict):
            return create_error_response(
                status_code=status.HTTP_400_BAD_REQUEST,
                code="INVALID_JSON",
                message="Request body must be a JSON object",
                fix="Send an event object, not a list or scalar",
                recovery="See the event contract in docs/designs/PROJECT_CONTEXT_V2.md",
                request_id=request.state.request_id,
            )

        # The server owns ingest_time (Plan 2 section 3.5): any client value is replaced, and event_time may be at
        # most CLOCK_SKEW_TOLERANCE_S ahead of this clock.
        ingest_time = datetime.now(timezone.utc)
        payload = {**payload, "ingest_time": ingest_time.isoformat()}
        event, errors = validate_event(payload, max_future_skew_s=settings.clock_skew_tolerance_s)
        if errors:
            error_details = [{"code": e.code, "message": e.message, "field": e.field} for e in errors]
            return create_error_response(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                code="VALIDATION_FAILED",
                message="Event failed canonical schema validation",
                fix="Ensure all required fields (schema_version, event_id, event_time, event_type, product_id, "
                    f"event_source) are valid and event_time is not more than {settings.clock_skew_tolerance_s:g} s "
                    "ahead of the server clock (ingest_time is set by the server)",
                recovery="Check data contracts in docs/designs/PROJECT_CONTEXT_V2.md",
                request_id=request.state.request_id,
                extra={"errors": error_details},
            )

        assert event is not None

        # The only write path of this endpoint is Kafka (D-08): no Cassandra write, the stream job updates the intent.
        topic = settings.kafka_topic_live
        key = kafka_key_of(payload)  # user_key (D-06/D-16): same key as the replay producer, one partition per user
        try:
            # P8-R4: one hard deadline for creating the producer AND sending (the kafka client can spend several timeouts
            # on a down broker: measured 3-8 s per request before this bound). The worker thread may still finish later.
            meta = await asyncio.wait_for(
                asyncio.get_running_loop().run_in_executor(  # not anyio's threadpool: waiting on that cannot be cancelled
                    None, app.state.producer_holder.send, topic, key, payload, settings.kafka_delivery_timeout_s),
                timeout=settings.kafka_delivery_timeout_s + 0.3)
        except asyncio.TimeoutError:
            app.state.metrics.kafka_failures.labels("timeout").inc()
            # no drop() here: it would take the holder lock the stuck worker may hold; that worker drops the producer when it fails
            return kafka_unavailable(request, f"no broker acknowledgement within {settings.kafka_delivery_timeout_s:g} s")
        except Exception as exc:  # noqa: BLE001 - no broker, timeout, serialization: all mean "not delivered"
            app.state.metrics.kafka_failures.labels("error").inc()
            return kafka_unavailable(request, f"{type(exc).__name__}: {exc}"[:200])

        return {
            "status": "accepted",
            "event_id": event.event_id,
            "ingest_time": ingest_time.isoformat(),
            "topic": getattr(meta, "topic", topic),
            "partition": getattr(meta, "partition", None),
            "offset": getattr(meta, "offset", None),
        }

    @app.get("/users/{user_key}/intent", status_code=status.HTTP_200_OK)
    def get_user_intent(user_key: str, request: Request, user_session: str | None = Query(default=None)) -> Any:
        is_healthy, message = app.state.repo.is_healthy()
        if not is_healthy:
            return create_error_response(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                code="STORAGE_UNAVAILABLE",
                message=f"Serving storage is unavailable: {message}",
                fix="Check that Cassandra is up and the keyspace exists",
                recovery="Check storage health at /health",
                request_id=request.state.request_id,
            )
        result = app.state.recommender.get_intent(user_key, user_session)
        shares = sorted(result.shares.items(), key=lambda kv: (-kv[1], kv[0]))
        return {
            "user_key": user_key,
            "user_session": user_session,
            "shares": {k: round(v, 6) for k, v in shares},
            "categories": [{"category_key": k, "share": round(v, 6)} for k, v in shares],
            "intent_updated_at": iso_utc(result.intent_updated_at),
            "config_version": result.config_version,
            "rows": result.rows,
        }

    @app.get("/recommendations/{user_key}", status_code=status.HTTP_200_OK)
    def get_recommendations(
        user_key: str,
        request: Request,
        limit: int = Query(default=10),
        user_session: str | None = Query(default=None),
    ) -> Any:
        if limit <= 0 or limit > 100:
            return create_error_response(
                status_code=status.HTTP_400_BAD_REQUEST,
                code="INVALID_LIMIT",
                message="Limit must be a positive integer between 1 and 100",
                fix="Provide a limit parameter such as ?limit=10",
                recovery="Omit limit parameter to use default 10",
                request_id=request.state.request_id,
            )

        is_healthy, message = app.state.repo.is_healthy()
        if not is_healthy:
            return create_error_response(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                code="STORAGE_UNAVAILABLE",
                message=f"Serving storage is unavailable: {message}",
                fix="Run `make batch-sample` to generate recommendations candidates",
                recovery="Check storage health at /health",
                request_id=request.state.request_id,
            )

        result = app.state.recommender.get_recommendations(user_key=user_key, limit=limit, user_session=user_session)
        app.state.metrics.reco_route.labels(result.route).inc()

        return {
            "user_key": user_key,
            "user_id": user_key,  # kept for older clients
            "recommendations": [r.to_dict() for r in result.items],
            "count": len(result.items),
            "fallback": result.route != "known_user",
            "route": result.route,
            "intent_updated_at": iso_utc(result.intent_updated_at),
            "intent_shares": {k: round(v, 6) for k, v in sorted(result.shares.items(), key=lambda kv: (-kv[1], kv[0]))},
            "config_version": result.config_version,
        }

    return app


app = create_app()
