#!/usr/bin/env python3
"""P10-T1 evidence: start the real API container (fixture keyspace), call every route once, then scrape GET /metrics.

    python scripts/metrics_sample.py     # -> evidence/metrics/api-metrics-sample-<run_id>.txt

The Compose stack (Cassandra + Kafka) must be up. The API container is removed afterwards.
"""

from __future__ import annotations

import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import tasks as T  # noqa: E402

NAME, URL = "p10-api", "http://localhost:8000"


def call(method: str, path: str, body: dict | None = None) -> tuple[int | None, str, float]:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(URL + path, data=data, method=method, headers={"Content-Type": "application/json"})
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=15) as r:
            return r.status, r.read().decode("utf-8"), time.perf_counter() - t0
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8"), time.perf_counter() - t0


def main() -> int:
    run_id = T._timestamp()
    out = T.ROOT / "evidence" / "metrics" / f"api-metrics-sample-{run_id}.txt"
    out.parent.mkdir(parents=True, exist_ok=True)
    subprocess.run(["docker", "rm", "-f", NAME], capture_output=True)
    T.run("metrics-sample", T.compose("run", "-d", "--name", NAME, "-p", "8000:8000", "-e", "CASSANDRA_KEYSPACE=ecommerce_fixture", "-e", "API_PRODUCE_TO_KAFKA=true",
                                      T.RUNNER, "uvicorn", "api.main:app", "--host", "0.0.0.0", "--port", "8000"))
    for _ in range(60):
        try:
            if call("GET", "/health")[0] == 200:
                break
        except OSError:
            pass
        time.sleep(2)
    now = datetime.now(timezone.utc).isoformat()
    event = {"schema_version": 1, "event_id": f"p10-{run_id}", "event_time": now, "event_type": "view", "product_id": 1001,
             "category_code": "electronics.smartphone", "user_id": "user-1", "user_session": f"p10-{run_id}", "event_source": "browser"}
    calls = [("GET", "/health", None), ("GET", "/products?limit=5", None), ("GET", "/recommendations/user-1?limit=5", None),
             ("GET", "/recommendations/no-such-user?limit=5", None), ("GET", "/recommendations/user-1?limit=0", None),
             ("GET", "/users/user-1/intent", None), ("POST", "/events", event), ("GET", "/nope", None)]
    lines = [f"# P10-T1 sample scrape  run_id={run_id}  API container {NAME} (fixture keyspace), one call of each route", "", "## calls"]
    for method, path, body in calls:
        status, text, secs = call(method, path, body)
        lines.append(f"{method} {path} -> {status} in {secs * 1000:.0f} ms")
    status, text, _ = call("GET", "/metrics")
    lines += ["", f"## GET /metrics -> {status}", ""]
    lines += [l for l in text.splitlines() if l.startswith("api_") or l.startswith("# HELP api_") or l.startswith("# TYPE api_")]
    out.write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
    subprocess.run(["docker", "rm", "-f", NAME], capture_output=True)
    print(out)
    return 0 if status == 200 else 1


if __name__ == "__main__":
    raise SystemExit(main())
