"""Live clicks while a replay is loading the stream (no browser): click -> state latency under load.

Run by ``tasks.py replay-load --live-clicks N`` inside the runner, fixture keyspace only (D-25/D-26). For each of N clicks a
fresh session of the fixture user ``user-1`` gets a ``view`` through the real API (never straight to Kafka); the script polls
``/recommendations`` until ``intent_updated_at`` is later than the event's server ``ingest_time`` and records the time. The
replay keeps the replay query busy; the live query is separate (D-28), so this shows what a click costs under load.
Writes ``evidence/commands/live-under-replay-<run_id>.txt`` and ``.json``.
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import time
from datetime import datetime, timezone
from pathlib import Path

from fastapi.testclient import TestClient

from adaptive_recommender.common.config import LAKE_KEYSPACE, Settings
from api.main import create_app
from scripts.run_e2e import delete_intent, event, poll_recommendations, wait_for_stream

USER = "user-1"  # fixture demo user with ALS candidates in ecommerce_fixture


def main(argv: list[str] | None = None) -> int:
    settings = dataclasses.replace(Settings.from_env(), api_produce_to_kafka=True)
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--run-id", required=True)
    p.add_argument("--clicks", type=int, default=3)
    p.add_argument("--interval", type=float, default=30.0, help="seconds between clicks")
    args = p.parse_args(argv)
    if settings.cassandra_keyspace == LAKE_KEYSPACE:
        print(f"REFUSED: the replay load runs on the fixture keyspace, not {LAKE_KEYSPACE}")
        return 2
    started = datetime.now(timezone.utc)
    lines = [f"# live clicks under replay load  run_id={args.run_id}  keyspace={settings.cassandra_keyspace}  user={USER}"]
    app = create_app(settings=settings)
    client = TestClient(app)
    product = next(x for x in app.state.repo.get_products(10) if "smartphone" in (x.category_code or ""))
    alive = wait_for_stream(started)
    lines.append(f"stream alive: {alive}")
    results, sessions = [], []
    for n in range(1, args.clicks + 1):
        session_id = f"live-load-{args.run_id}-{n}"
        sessions.append(session_id)
        url = f"/recommendations/{USER}?user_session={session_id}&limit=10"
        t0 = time.perf_counter()
        body = client.post("/events", json=event(f"{args.run_id}-live{n}", n, "view", product, USER, session_id)).json()
        ingest = body["ingest_time"]
        data, seconds = poll_recommendations(client, url, lambda d: d.get("intent_updated_at") is not None
                                             and d["intent_updated_at"] > ingest, max_s=60.0)
        ok = bool(data and data.get("intent_updated_at") and data["intent_updated_at"] > ingest)
        results.append({"click": n, "session": session_id, "found": ok, "click_to_state_s": round(seconds, 2),
                        "post_s": round(time.perf_counter() - t0 - seconds, 2), "route": (data or {}).get("route")})
        lines.append(json.dumps(results[-1]))
        print(lines[-1], flush=True)
        if n < args.clicks:
            time.sleep(args.interval)
    for session_id in sessions:
        delete_intent(settings, USER, session_id)
    seconds_list = [r["click_to_state_s"] for r in results if r["found"]]
    summary = {"run_id": args.run_id, "clicks": results, "all_found": all(r["found"] for r in results),
               "min_s": min(seconds_list, default=None), "max_s": max(seconds_list, default=None),
               "mean_s": round(sum(seconds_list) / len(seconds_list), 2) if seconds_list else None,
               "within_ui_limit_15s": bool(seconds_list) and max(seconds_list) <= 15.0}
    lines += ["", "summary: " + json.dumps(summary), "VERDICT: LIVE UNDER REPLAY LOAD " + ("OK" if summary["all_found"] else "FAILED")]
    out = Path("evidence/commands")
    out.mkdir(parents=True, exist_ok=True)
    (out / f"live-under-replay-{args.run_id}.txt").write_text("\n".join(lines) + "\n", encoding="utf-8")
    (out / f"live-under-replay-{args.run_id}.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print("\n".join(lines[-2:]))
    return 0 if summary["all_found"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
