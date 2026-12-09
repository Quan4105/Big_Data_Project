"""P5-T9 end-to-end v2: live clicks through the API -> Kafka -> Structured Streaming -> Cassandra -> API.

Prerequisites (``tasks.py e2e`` does them, D-26): stack up, streaming service running on the SAME keyspace with a fresh
checkpoint and the topics' latest offsets. This script:

1. loads the persona (``scripts/pick_persona.py``; a warm S10 user whose favourite category is not smartphones) and
   removes any leftover ``session_intent_v2`` rows of the persona/session and of the anonymous probe session (D-26: in the
   lake keyspace only these rows are ever deleted);
2. baseline recommendations for the persona with a fresh session (route must be ``known_user``);
3. POSTs 4 live smartphone events through the API (never straight to Kafka) and polls ``/recommendations`` until
   ``intent_updated_at`` appears; click -> first state row and click -> all 4 events aggregated are measured;
4. asserts: >= 3 of the top-10 are smartphones, route ``known_user``, intent share of smartphones >= 0.5, at least one item
   with reason ``session_intent`` / ``session_category_popular``;
5. DLQ: an unparseable record produced to the live topic must appear in ``ecommerce.dlq`` (``unparseable_json``);
6. anonymous: ``/recommendations/anonymous`` is ``global_popular``; two live events without a user id give the session
   key ``anon:<session>`` and route ``session_only``;
7. removes the e2e rows again and writes ``evidence/commands/e2e-v2-<run_id>.txt`` (this script only).
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from adaptive_recommender.common.config import Settings
from adaptive_recommender.streaming.progress import PROGRESS_DIR, read_progress

EVIDENCE = Path("evidence/commands")
SMARTPHONE = "electronics.smartphone"
POLL_INTERVAL_S = 0.5
POLL_MAX_S = 45.0
EXPECTED_RAW = 1.0 + 1.0 + 4.0 + 1.0  # view, view, cart, view with config/ranking.json session_weights


class Report:
    def __init__(self, run_id: str) -> None:
        self.lines = [f"# e2e v2 run_id={run_id}"]
        self.checks: list[tuple[bool | None, str]] = []

    def log(self, text: str) -> None:
        print(text, flush=True)
        self.lines.append(text)

    def check(self, ok: bool | None, name: str, detail: str = "") -> bool:
        self.checks.append((ok, name))
        tag = "PASSED" if ok else "UNCONFIRMED" if ok is None else "FAILED"
        self.log(f"[{tag}] {name}" + (f" ({detail})" if detail else ""))
        return bool(ok)

    @property
    def passed(self) -> bool:
        return all(ok for ok, _ in self.checks)


def cassandra_session(settings: Settings):
    from cassandra.cluster import Cluster

    cluster = Cluster([settings.cassandra_host], port=settings.cassandra_port, connect_timeout=10.0)
    return cluster, cluster.connect(settings.cassandra_keyspace)


def delete_intent(settings: Settings, user_key: str, session_id: str) -> None:
    cluster, session = cassandra_session(settings)
    try:
        session.execute("DELETE FROM session_intent_v2 WHERE user_key = %s AND user_session = %s", (user_key, session_id))
    finally:
        cluster.shutdown()


def intent_rows(settings: Settings, user_key: str, session_id: str) -> list[Any]:
    cluster, session = cassandra_session(settings)
    try:
        return list(session.execute("SELECT * FROM session_intent_v2 WHERE user_key = %s AND user_session = %s",
                                    (user_key, session_id)))
    finally:
        cluster.shutdown()


def wait_for_stream(started: datetime, timeout_s: float = 180.0) -> str | None:
    """The stream is alive when a progress line of ``session_intent_live`` was logged after this script started."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        files = sorted(PROGRESS_DIR.glob("*.jsonl"), key=lambda f: f.stat().st_mtime)
        for f in reversed(files[-2:]):
            for line in reversed(read_progress(f)):
                if line.get("name") == "session_intent_live" and datetime.fromisoformat(line["logged_at"]) >= started:
                    return str(f)
        time.sleep(2.0)
    return None


def event(run_id: str, n: int, event_type: str, product: Any, user_id: str | None, session_id: str) -> dict[str, Any]:
    return {"schema_version": 1, "event_id": f"e2e-{run_id}-{n}", "event_time": datetime.now(timezone.utc).isoformat(),
            "event_type": event_type, "product_id": product.product_id, "category_code": SMARTPHONE,
            "brand": product.brand, "price": product.average_price or 100.0, "user_id": user_id,
            "user_session": session_id, "event_source": "browser"}


def poll_recommendations(client: Any, url: str, until, max_s: float = POLL_MAX_S) -> tuple[dict[str, Any] | None, float]:
    t0 = time.perf_counter()
    last = None
    while time.perf_counter() - t0 < max_s:
        last = client.get(url).json()
        if until(last):
            return last, time.perf_counter() - t0
        time.sleep(POLL_INTERVAL_S)
    return last, time.perf_counter() - t0


def dlq_probe(settings: Settings, run_id: str, wait_s: float = 60.0) -> dict[str, Any] | None:
    from confluent_kafka import Producer
    from kafka import KafkaConsumer, TopicPartition

    bootstrap = [s.strip() for s in settings.kafka_bootstrap_servers.split(",")]
    consumer = KafkaConsumer(bootstrap_servers=bootstrap, consumer_timeout_ms=1000, enable_auto_commit=False)
    parts = [TopicPartition(settings.kafka_topic_dlq, p) for p in sorted(consumer.partitions_for_topic(settings.kafka_topic_dlq) or [])]
    consumer.assign(parts)
    consumer.seek_to_end(*parts)
    start = {tp: consumer.position(tp) for tp in parts}
    probe = f'{{"probe": "e2e-{run_id}", "broken": '  # not valid JSON
    producer = Producer({"bootstrap.servers": settings.kafka_bootstrap_servers})
    producer.produce(settings.kafka_topic_live, value=probe.encode("utf-8"), key=None)
    producer.flush(10)
    for tp, off in start.items():
        consumer.seek(tp, off)
    deadline = time.monotonic() + wait_s
    try:
        while time.monotonic() < deadline:
            for record in consumer:
                body = json.loads(record.value.decode("utf-8"))
                if f"e2e-{run_id}" in (body.get("raw_value") or ""):
                    return body
    finally:
        consumer.close()
    return None


def main(argv: list[str] | None = None) -> int:
    settings = dataclasses.replace(Settings.from_env(), api_produce_to_kafka=True)
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--run-id", default=datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"))
    p.add_argument("--persona", default="evidence/e2e/persona-20261130T085535Z.json")
    p.add_argument("--evidence-path", default=None)
    args = p.parse_args(argv)
    run_id = args.run_id
    report = Report(run_id)
    started = datetime.now(timezone.utc)
    persona = json.loads(Path(args.persona).read_text(encoding="utf-8"))
    user = str(persona["user_id"])
    session_id = f"e2e-{run_id}"
    anon_session = f"e2e-anon-{run_id}"
    anon_key = f"anon:{anon_session}"
    report.log(f"keyspace={settings.cassandra_keyspace} persona={user} (favourite {persona['favorite_category_key']}, "
               f"{persona['total_events']} October events) session={session_id} spark.sql.iceberg.vectorization.enabled=false (not read here)")

    from fastapi.testclient import TestClient

    from api.main import create_app

    app = create_app(settings=settings)
    client = TestClient(app)
    repo = app.state.repo
    report.check(client.get("/health").status_code == 200, "Serving API /health returned 200", repo.is_healthy()[1])

    for key, sess in ((user, session_id), (anon_key, anon_session)):  # D-26: only these rows may be removed
        delete_intent(settings, key, sess)
    stream_file = wait_for_stream(started)
    report.check(stream_file is not None, "streaming service is alive (progress of session_intent_live)", stream_file or "none")
    if stream_file is None:
        return finish(report, settings, args, started, 1)

    # ---- baseline
    base_url = f"/recommendations/{user}?user_session={session_id}&limit=10"
    baseline = client.get(base_url).json()
    base_phones = sum(1 for r in baseline["recommendations"] if r.get("category_key") == SMARTPHONE)
    report.check(baseline["route"] == "known_user" and baseline["intent_updated_at"] is None,
                 "baseline route is known_user without session intent", f"route={baseline['route']}")
    report.log(f"baseline top-10 smartphones: {base_phones}; rank 1 product {baseline['recommendations'][0]['product_id']} "
               f"reason {baseline['recommendations'][0]['reason']}; config {baseline['config_version']}")

    # ---- live clicks through the API
    phones = [repo.get_product(c.product_id) for c in repo.get_category_popular(SMARTPHONE, 4)]
    phones = [x for x in phones if x is not None][:3]
    plan = [("view", 0), ("view", 1), ("cart", 0), ("view", 2)]
    t_click = time.perf_counter()
    first_ingest = None
    for n, (etype, idx) in enumerate(plan, start=1):
        resp = client.post("/events", json=event(run_id, n, etype, phones[idx], user, session_id))
        body = resp.json()
        report.check(resp.status_code == 202, f"POST /events {etype} accepted via the API",
                     f"partition {body.get('partition')} offset {body.get('offset')} ingest {body.get('ingest_time')}")
        first_ingest = first_ingest or body.get("ingest_time")
    posted_s = time.perf_counter() - t_click

    after, first_state_s = poll_recommendations(
        client, base_url, lambda d: d.get("intent_updated_at") is not None and d["intent_updated_at"] > first_ingest)
    report.check(after is not None and after["intent_updated_at"] is not None and after["intent_updated_at"] > first_ingest,
                 "intent_updated_at changed after the live clicks", f"click -> first state row {first_state_s:.2f} s")

    def all_in(_: dict[str, Any]) -> bool:
        return abs(sum(r.raw_score for r in intent_rows(settings, user, session_id)) - EXPECTED_RAW) < 1e-9

    all_s = None
    t_all = time.perf_counter()
    while time.perf_counter() - t_all < POLL_MAX_S:
        if all_in({}):
            all_s = time.perf_counter() - t_click
            break
        time.sleep(POLL_INTERVAL_S)
    report.check(all_s is not None, f"all 4 events aggregated (raw_score {EXPECTED_RAW})",
                 f"click -> all events in state {all_s:.2f} s" if all_s else "timeout")
    after = client.get(base_url).json()
    rows = intent_rows(settings, user, session_id)
    server_ms = [(r.processed_time - r.max_ingest_time).total_seconds() * 1000 for r in rows if r.processed_time and r.max_ingest_time]
    report.log(f"POSTs took {posted_s:.2f} s; stream-side ingest->state ms per row: {[round(x) for x in server_ms]}")

    phones_after = [r for r in after["recommendations"] if r.get("category_key") == SMARTPHONE]
    report.check(len(phones_after) >= 3, "top-10 has >= 3 items of the session category (smartphone)",
                 f"{len(phones_after)} after vs {base_phones} before")
    report.check(after["route"] == "known_user", "route stays known_user", f"route={after['route']}")
    report.check(after["intent_shares"].get(SMARTPHONE, 0.0) >= 0.5, "smartphone intent share >= 0.5",
                 f"shares {after['intent_shares']}")
    reasons = [r["reason"] for r in after["recommendations"]]
    report.check(any(x in ("session_intent", "session_category_popular") for x in reasons),
                 "an item is explained by the session intent", f"reasons {reasons}")
    intent = client.get(f"/users/{user}/intent?user_session={session_id}").json()
    report.check(intent["shares"].get(SMARTPHONE, 0) >= 0.5 and intent["intent_updated_at"] is not None,
                 "GET /users/{user_key}/intent returns the shares", json.dumps(intent["shares"]))

    # ---- DLQ
    dlq = dlq_probe(settings, run_id)
    report.check(dlq is not None and dlq.get("quality_error") == "unparseable_json",
                 "unparseable probe record observed in the DLQ topic",
                 f"{dlq['source_topic']}:{dlq['partition']}:{dlq['offset']}" if dlq else "not seen within 60 s")

    # ---- anonymous
    anon = client.get("/recommendations/anonymous?limit=5").json()
    report.check(anon["route"] == "global_popular" and anon["fallback"] is True,
                 "cold-start fallback for the anonymous user", f"route={anon['route']}")
    for n, etype in enumerate(("view", "cart"), start=1):
        client.post("/events", json=event(run_id, 100 + n, etype, phones[0], None, anon_session))
    anon_after, anon_s = poll_recommendations(
        client, f"/recommendations/{anon_key}?user_session={anon_session}&limit=10",
        lambda d: d.get("intent_updated_at") is not None)
    report.check(anon_after is not None and anon_after["route"] == "session_only",
                 "anonymous session gets intent under the anon: key (route session_only)",
                 f"{anon_key} click -> state {anon_s:.2f} s")

    summary = {"click_to_first_state_s": round(first_state_s, 2), "click_to_all_events_s": round(all_s, 2) if all_s else None,
               "stream_ingest_to_state_ms": [round(x) for x in server_ms], "anonymous_click_to_state_s": round(anon_s, 2)}
    report.log("latency summary: " + json.dumps(summary))
    for key, sess in ((user, session_id), (anon_key, anon_session)):
        delete_intent(settings, key, sess)  # D-26: leave no e2e rows behind
    report.log(f"cleanup: removed the rows of {user}/{session_id} and {anon_key}")
    return finish(report, settings, args, started, 0 if report.passed else 1, summary)


def finish(report: Report, settings: Settings, args: argparse.Namespace, started: datetime, code: int,
           summary: dict[str, Any] | None = None) -> int:
    report.log("=" * 78)
    report.log("VERDICT: E2E V2 " + ("PASSED" if code == 0 and report.passed else "FAILED"))
    path = Path(args.evidence_path or EVIDENCE / f"e2e-v2-{args.run_id}.txt")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("\n".join(report.lines) + "\n", encoding="utf-8")
    if summary is not None:
        path.with_suffix(".json").write_text(json.dumps({"run_id": args.run_id, "keyspace": settings.cassandra_keyspace,
                                                         "started": started.isoformat(), "latency": summary,
                                                         "checks": [{"ok": ok, "name": n} for ok, n in report.checks]}, indent=2) + "\n",
                                             encoding="utf-8")
    print(f"evidence: {path}")
    return 0 if code == 0 and report.passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
