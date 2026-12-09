"""End-to-end verification script for Milestone Gate G2 vertical slice.

Verifies:
1. Health check of Cassandra and Serving API.
2. Initial ALS baseline recommendation retrieval.
3. Live clickstream event production into Kafka (`ecommerce.live`).
4. Spark Structured Streaming aggregation, watermarking, deduplication, and Cassandra state sink.
5. Adaptive session-aware re-ranking demonstrating rank shift without ALS retraining.
6. Dead-Letter Queue (DLQ) routing for corrupted events into Kafka (`ecommerce.dlq`).
7. Cold-start popularity fallback for anonymous/unknown users.
8. Evidence generation written to stdout and evidence/commands/e2e-sample.txt.

Every verdict comes from a real boolean via ``common/e2e_report.render_report``; the
process exits 1 unless all required checks pass. The stream reads from offsets captured
just before the test events are produced, with a fresh checkpoint per run.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from fastapi.testclient import TestClient

from adaptive_recommender.common.config import Settings
from adaptive_recommender.common.kafka_topics import require_topics
from adaptive_recommender.common.e2e_report import (
    STATUS_FAILED,
    STATUS_PASSED,
    render_report,
    status_label,
)
from adaptive_recommender.common.provenance import collect_provenance
from adaptive_recommender.serving.repositories import resolve_serving_repository
from adaptive_recommender.streaming.progress import read_progress
from adaptive_recommender.streaming.stream_events import run_stream_pipeline
from api.main import create_app
from scripts.seed_cassandra import seed_cassandra


def clear_session_intent(host: str, port: int, user_id: str, session_id: str, keyspace: str) -> None:
    try:
        from cassandra.cluster import Cluster

        cluster = Cluster([host], port=port, connect_timeout=5.0)
        session = cluster.connect(keyspace)
        # session_intent_v2 is keyed by user_key (the user id for a known user, D-06)
        stmt = session.prepare("DELETE FROM session_intent_v2 WHERE user_key = ? AND user_session = ?")
        session.execute(stmt, (user_id, session_id))
        cluster.shutdown()
    except Exception as exc:
        print(f"Warning: Could not clear session intent: {exc}", file=sys.stderr)


def capture_end_offsets(bootstrap_servers: str, topics: list[str]) -> dict[str, dict[str, int]] | None:
    """Return the current end offset of every partition of ``topics`` (Spark JSON shape).

    Used as ``startingOffsets`` so the e2e stream reads only the events produced by this
    run, not older topic contents. Returns None if any topic has no known partitions.
    """
    consumer = None
    try:
        from kafka import KafkaConsumer, TopicPartition

        consumer = KafkaConsumer(bootstrap_servers=[s.strip() for s in bootstrap_servers.split(",")])
        tps = []
        for topic in topics:
            partitions = consumer.partitions_for_topic(topic)
            if not partitions:
                return None
            tps.extend(TopicPartition(topic, p) for p in partitions)
        ends = consumer.end_offsets(tps)
    except Exception as exc:
        print(f"Warning: could not capture Kafka end offsets: {exc}", file=sys.stderr)
        return None
    finally:
        if consumer is not None:
            try:
                consumer.close()
            except Exception as exc:  # closing is best-effort
                print(f"Notice: Kafka consumer close failed: {exc}", file=sys.stderr)
    offsets: dict[str, dict[str, int]] = {}
    for tp, off in ends.items():
        offsets.setdefault(tp.topic, {})[str(tp.partition)] = int(off)
    return offsets


def _test_event(
    event_type: str,
    product: dict[str, Any],
    user_id: str,
    session_id: str,
    now: str,
    event_id: str,
    source: str,
) -> dict[str, Any]:
    return {
        "schema_version": 1,
        "event_id": event_id,
        "event_time": now,
        "ingest_time": now,
        "event_type": event_type,
        "product_id": product["product_id"],
        "category_id": product.get("category_id"),
        "category_code": product.get("category_code"),
        "brand": product.get("brand"),
        "price": product.get("price"),
        "user_id": user_id,
        "user_session": session_id,
        "event_source": source,
    }


def produce_test_events(
    bootstrap_servers: str,
    topic: str,
    user_id: str,
    session_id: str,
    product: dict[str, Any],
) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    """Produce view + cart for ``product`` (metadata from the serving store) and one invalid probe."""
    from kafka import KafkaProducer

    producer = KafkaProducer(
        bootstrap_servers=[s.strip() for s in bootstrap_servers.split(",")],
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
        retries=3,
    )

    now = datetime.now(timezone.utc).isoformat()
    stamp = int(time.time())

    event_view = _test_event("view", product, user_id, session_id, now, f"e2e-view-{user_id}-{stamp}", "e2e_test")
    event_cart = _test_event("cart", product, user_id, session_id, now, f"e2e-cart-{user_id}-{stamp}", "e2e_test")
    # Invalid probe: unknown event type, negative product id and price -> must reach the DLQ.
    event_invalid = _test_event(
        "invalid_probe_action",
        {**product, "product_id": -99, "price": -100.0},
        user_id,
        session_id,
        now,
        f"e2e-dlq-corrupted-{stamp}",
        "e2e_test_dlq",
    )

    producer.send(topic, key=user_id, value=event_view)
    producer.send(topic, key=user_id, value=event_cart)
    producer.send(topic, key=user_id, value=event_invalid)
    producer.flush()
    producer.close()

    return event_view, event_cart, event_invalid


def verify_dlq_message(bootstrap_servers: str, dlq_topic: str, expected_id: str, timeout_seconds: int = 5) -> dict[str, Any] | None:
    try:
        from kafka import KafkaConsumer

        consumer = KafkaConsumer(
            dlq_topic,
            bootstrap_servers=[s.strip() for s in bootstrap_servers.split(",")],
            auto_offset_reset="earliest",
            consumer_timeout_ms=timeout_seconds * 1000,
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        )
        for msg in consumer:
            val = msg.value
            if not isinstance(val, dict):
                continue
            # P5 DLQ record: key = event_id (or topic:partition:offset), value = {raw_value, quality_error, source_topic, ...}
            key = msg.key.decode("utf-8", "replace") if isinstance(msg.key, bytes) else msg.key
            if key == expected_id or val.get("event_id") == expected_id or expected_id in str(val.get("raw_value", "")):
                consumer.close()
                return val
        consumer.close()
    except Exception as exc:
        print(f"Warning: DLQ inspection exception: {exc}", file=sys.stderr)
    return None


def run_g2_e2e(
    kafka_bootstrap: str | None = None,
    cassandra_host: str | None = None,
    cassandra_port: int | None = None,
    topic: str | None = None,
    dlq_topic: str | None = None,
    evidence_path: str = "evidence/commands/e2e-sample.txt",
    session_product_id: int = 1002,
    settings: Settings | None = None,
) -> dict[str, Any]:
    settings = settings or Settings.from_env()
    kafka_bootstrap = kafka_bootstrap or settings.kafka_bootstrap_servers
    cassandra_host = cassandra_host or settings.cassandra_host
    cassandra_port = cassandra_port or settings.cassandra_port
    topic = topic or settings.kafka_topic_live
    dlq_topic = dlq_topic or settings.kafka_topic_dlq

    started_at = datetime.now(timezone.utc)
    started_clock = time.monotonic()
    target_user = "user-2"
    target_session = f"session-e2e-{int(time.time())}"
    input_topics = [settings.kafka_topic_replay, topic]

    print("=== Starting Milestone Gate G2 End-to-End Verification ===")
    print(f"Target User: {target_user} | Target Session: {target_session}")

    result: dict[str, Any] = {
        "started_at": started_at.isoformat(),
        "user_id": target_user,
        "session_id": target_session,
        "kafka_bootstrap": kafka_bootstrap,
        "cassandra": f"{cassandra_host}:{cassandra_port}",
        "expected_product_id": session_product_id,
        "provenance": collect_provenance(),
    }

    # 1. Health & Database Seeding
    print("[1/7] Seeding Cassandra tables with Gold candidates and product stats...")
    seed_res = seed_cassandra(host=cassandra_host, port=cassandra_port)
    print(f"      Seeded {seed_res['candidates_seeded']} candidates, {seed_res['products_seeded']} products.")

    # Topics are created only by kafka-init (D-15); fail fast if they are missing.
    require_topics(kafka_bootstrap, [topic, dlq_topic, settings.kafka_topic_replay])
    clear_session_intent(cassandra_host, cassandra_port, target_user, target_session, settings.cassandra_keyspace)

    # 2. Serving App Initialization
    print("[2/7] Verifying Serving API health...")
    repo = resolve_serving_repository(
        data_dir=settings.data_dir, cassandra_host=cassandra_host, cassandra_port=cassandra_port
    )
    app = create_app(repository=repo, settings=settings)
    client = TestClient(app)

    health_resp = client.get("/health")
    result["api_health_ok"] = health_resp.status_code == 200
    result["api_storage"] = health_resp.json().get("storage") if result["api_health_ok"] else health_resp.text
    print(f"      API /health: {status_label(result['api_health_ok'])} ({result['api_storage']})")

    # Session product metadata comes from the serving store, not literals.
    product_stat = repo.get_product(session_product_id)
    if product_stat is None:
        raise RuntimeError(f"Product {session_product_id} not found in serving store; run batch + seed first")
    product = {
        "product_id": product_stat.product_id,
        "category_id": None,  # not part of ProductStat; optional in the event contract
        "category_code": product_stat.category_code,
        "brand": product_stat.brand,
        "price": product_stat.average_price,
    }

    # 3. Query Baseline Recommendations
    print("[3/7] Querying baseline recommendations for user before live clickstream...")
    baseline_resp = client.get(f"/recommendations/{target_user}?user_session={target_session}&limit=4")
    result["baseline_recs"] = (
        baseline_resp.json().get("recommendations", []) if baseline_resp.status_code == 200 else []
    )

    # 4. Capture offsets right before producing, then inject events into Kafka
    start_offsets = capture_end_offsets(kafka_bootstrap, input_topics)
    starting_offsets = json.dumps(start_offsets) if start_offsets else "earliest"
    print(f"[4/7] Producing test events to '{topic}' (startingOffsets={starting_offsets})...")
    ev_view, ev_cart, ev_invalid = produce_test_events(kafka_bootstrap, topic, target_user, target_session, product)
    result["events"] = [dict(ev, topic=topic) for ev in (ev_view, ev_cart, ev_invalid)]

    # 5. Execute Spark Structured Streaming Pipeline with a fresh checkpoint per run
    # Unique per run, so the stream never resumes from an older checkpoint.
    checkpoint_dir = settings.checkpoint_path("e2e_test/" + started_at.strftime("%Y%m%dT%H%M%S%fZ"))

    print("[5/7] Executing Spark Structured Streaming micro-batch pipeline...")
    stream_manifest = run_stream_pipeline(
        bootstrap_servers=kafka_bootstrap,
        input_topics=",".join(input_topics),
        dlq_topic=dlq_topic,
        cassandra_host=cassandra_host,
        cassandra_port=cassandra_port,
        checkpoint_dir=checkpoint_dir,
        watermark="10 minutes",
        once=True,
        starting_offsets=starting_offsets,
        settings=settings,
    )
    result["stream_manifest"] = stream_manifest
    progress_lines = read_progress(stream_manifest["progress_jsonl"])
    end_offsets: dict[str, Any] = {}
    for line in progress_lines:  # last reported end offsets of the intent queries
        if line.get("name", "").startswith("session_intent") and line.get("endOffsets"):
            end_offsets.update(line["endOffsets"])
    result["kafka_offsets"] = {
        "start": start_offsets or "earliest (offset capture failed)",
        "end": end_offsets or None,
    }
    print(
        f"      Stream completed: {stream_manifest['intents_written']} intents written, "
        f"{stream_manifest['dlq_messages_added']} DLQ messages added."
    )

    # 6. Query Adaptive Recommendations
    print("[6/7] Querying recommendations after live streaming intent updates...")
    adapted_resp = client.get(f"/recommendations/{target_user}?user_session={target_session}&limit=4")
    result["adapted_recs"] = (
        adapted_resp.json().get("recommendations", []) if adapted_resp.status_code == 200 else []
    )

    # 7. DLQ and Cold-Start Fallback Verification
    print("[7/7] Verifying DLQ routing and cold-start fallback...")
    dlq_record = verify_dlq_message(kafka_bootstrap, dlq_topic, ev_invalid["event_id"], timeout_seconds=10)
    result["dlq_verified"] = dlq_record is not None
    print(f"      DLQ verification: {status_label(result['dlq_verified'], unconfirmed_on_false=True)}")

    fallback_resp = client.get("/recommendations/anonymous-guest?limit=3")
    result["fallback_verified"] = fallback_resp.status_code == 200 and fallback_resp.json().get("fallback") is True
    print(f"      Cold-start fallback verification: {status_label(result['fallback_verified'])}")

    result["duration_s"] = f"{time.monotonic() - started_clock:.2f}"

    evidence_report, passed = render_report(result)
    print("\n" + evidence_report)

    out_file = Path(evidence_path)
    out_file.parent.mkdir(parents=True, exist_ok=True)
    out_file.write_text(evidence_report, encoding="utf-8")
    print(f"Evidence recorded at: {out_file}")

    result["status"] = STATUS_PASSED if passed else STATUS_FAILED
    result["passed"] = passed
    result["evidence_path"] = str(out_file)
    return result


def main() -> int:
    settings = Settings.from_env()
    parser = argparse.ArgumentParser(description="Milestone Gate G2 End-to-End Verification")
    parser.add_argument("--kafka-bootstrap", default=settings.kafka_bootstrap_servers, type=str)
    parser.add_argument("--cassandra-host", default=settings.cassandra_host, type=str)
    parser.add_argument("--cassandra-port", default=settings.cassandra_port, type=int)
    parser.add_argument("--topic", default=settings.kafka_topic_live, type=str)
    parser.add_argument("--dlq-topic", default=settings.kafka_topic_dlq, type=str)
    parser.add_argument("--evidence-path", default="evidence/commands/e2e-sample.txt", type=str)
    args = parser.parse_args()

    try:
        res = run_g2_e2e(
            kafka_bootstrap=args.kafka_bootstrap,
            cassandra_host=args.cassandra_host,
            cassandra_port=args.cassandra_port,
            topic=args.topic,
            dlq_topic=args.dlq_topic,
            evidence_path=args.evidence_path,
            settings=settings,
        )
    except Exception as exc:
        print(f"\nFATAL: Verification failed with error: {exc}", file=sys.stderr)
        import traceback

        traceback.print_exc()
        return 1

    adapted_top = (res.get("adapted_recs") or [{}])[0]
    print("\nVerification Result:")
    print(
        json.dumps(
            {
                "status": res["status"],
                "user_id": res["user_id"],
                "adapted_top_product": adapted_top.get("product_id"),
                "adapted_top_reason": adapted_top.get("reason"),
                "evidence_path": res["evidence_path"],
            },
            indent=2,
        )
    )
    return 0 if res["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
