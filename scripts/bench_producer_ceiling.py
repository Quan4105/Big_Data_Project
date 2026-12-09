"""P5-T4 ``tasks.py bench producer-ceiling``: the replay producer's maximum achieved rate on this machine.

Sends part of the November S10 replay export with ``--max`` (unthrottled) to ``ecommerce.replay`` (6 partitions, the topic
the replay really uses; topics are created only by kafka-init, D-15): a dry run (event construction + JSON serialization
only), then real sends with 1 and 2 workers. Run it with the stream service stopped (it would process these events).
Whatever is measured is recorded in ``evidence/batch/bench-producer-ceiling-<ts>.json``.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
from datetime import datetime, timezone
from pathlib import Path

from adaptive_recommender.common.config import Settings
from adaptive_recommender.streaming.replay_producer import ReplayConfig, run_replay

def main(argv: list[str] | None = None) -> int:
    settings = Settings.from_env()
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--input", default="data/generated/replay/S10")
    p.add_argument("--days", default="1-2")
    p.add_argument("--limit", type=int, default=300_000)
    args = p.parse_args(argv)
    days = tuple(int(x) for x in args.days.split("-"))
    topic = settings.kafka_topic_replay
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    runs = []
    for label, workers, dry in (("dry-run (serialization only)", 1, True), ("kafka, 1 worker", 1, False),
                                ("kafka, 2 workers", 2, False)):
        cfg = ReplayConfig(input_path=args.input, topic=topic, bootstrap_servers=settings.kafka_bootstrap_servers,
                           max_rate=True, workers=workers, limit=args.limit, dry_run=dry, days=days,
                           manifest_dir="data/generated/manifests", run_id=f"bench-{ts}-{workers}{'d' if dry else 'k'}")
        m = run_replay(cfg)
        run = {"label": label, "workers": workers, "dry_run": dry, "sent": m["events_sent"],
               "delivered": m["events_delivered"], "failed": m["events_failed"], "elapsed_seconds": m["elapsed_seconds"],
               "achieved_rate_per_s": m["achieved_rate_per_s"], "errors": m["errors"], "manifest": f"replay-{m['run_id']}.json"}
        runs.append(run)
        print(f"{label}: {run['achieved_rate_per_s']} events/s ({run['delivered']} delivered, {run['failed']} failed)", flush=True)
    result = {"benchmark": "producer-ceiling", "recorded_at": ts, "input": args.input, "days": args.days,
              "limit": args.limit, "topic": topic, "mode": "--max (unthrottled)",
              "producer_config": "confluent-kafka linger.ms=5 batch.size=262144 compression=lz4 acks=all idempotence=true",
              "machine": {"cpu_count": os.cpu_count(), "platform": platform.platform(), "note": "Docker Desktop VM 6 CPU / 9.7 GiB; Kafka, Cassandra and HDFS running"},
              "expected": ">= 20k/s with --max --workers 2 (plan); recorded as measured", "runs": runs}
    out = Path("evidence/batch")
    out.mkdir(parents=True, exist_ok=True)
    path = out / f"bench-producer-ceiling-{ts}.json"
    path.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    print(f"recorded: {path}")
    return 0 if all(r["failed"] == 0 for r in runs) else 1


if __name__ == "__main__":
    raise SystemExit(main())
