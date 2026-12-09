"""P5-T5 lag measurement: ``lag = sum(latest_offset - processed_end_offset)`` per partition, per streaming query.

Spark does not commit consumer-group offsets, so group lag is meaningless. Instead:
* ``processed``: the ``endOffset`` of the query's latest progress line in ``data/generated/metrics/stream_progress/<run>.jsonl``
  (``session_intent_live`` reads ``ecommerce.live``, ``session_intent_replay`` reads ``ecommerce.replay``);
* ``latest``: the broker's high watermark from ``confluent_kafka.Consumer.get_watermark_offsets``.

CLI: ``python -m adaptive_recommender.streaming.lag --progress auto --interval 5 --duration 600`` appends one JSON line
per sample and query to ``data/generated/metrics/stream_lag/<run_id>.jsonl``.
"""

from __future__ import annotations

import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping

from adaptive_recommender.common.config import Settings
from adaptive_recommender.streaming.progress import PROGRESS_DIR, read_progress

LAG_DIR = Path("data/generated/metrics/stream_lag")


def query_topics(settings: Settings) -> dict[str, str]:
    return {"session_intent_live": settings.kafka_topic_live, "session_intent_replay": settings.kafka_topic_replay}


def processed_end_offsets(progress_lines: list[dict[str, Any]], query: str, topic: str) -> dict[int, int]:
    """End offsets (next offset to read) per partition from the latest progress line of ``query`` (empty if none)."""
    for line in reversed(progress_lines):
        if line.get("name") == query:
            return {int(p): int(o) for p, o in (line.get("endOffsets") or {}).get(topic, {}).items()}
    return {}


def compute_lag(latest: Mapping[int, int], processed: Mapping[int, int]) -> dict[str, Any]:
    """Per-partition and total lag; a partition the query has not reported yet counts from offset 0."""
    parts = {}
    for partition, high in sorted(latest.items()):
        done = processed.get(partition, 0)
        parts[str(partition)] = {"latest": high, "processed": done, "lag": max(0, high - done)}
    return {"partitions": parts, "total_lag": sum(p["lag"] for p in parts.values())}


def latest_offsets(bootstrap_servers: str, topic: str, timeout: float = 10.0) -> dict[int, int]:
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer({"bootstrap.servers": bootstrap_servers, "group.id": "lag-probe", "enable.auto.commit": False})
    try:
        meta = consumer.list_topics(topic, timeout=timeout)
        topic_meta = meta.topics.get(topic)
        if topic_meta is None or topic_meta.error is not None:
            return {}
        return {p: consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=timeout)[1] for p in topic_meta.partitions}
    finally:
        consumer.close()


def sample(settings: Settings, progress_path: Path | str) -> list[dict[str, Any]]:
    lines = read_progress(progress_path)
    out = []
    for query, topic in query_topics(settings).items():
        lag = compute_lag(latest_offsets(settings.kafka_bootstrap_servers, topic),
                          processed_end_offsets(lines, query, topic))
        out.append({"ts": datetime.now(timezone.utc).isoformat(), "query": query, "topic": topic, **lag})
    return out


def newest_progress() -> Path | None:
    files = sorted(PROGRESS_DIR.glob("*.jsonl"), key=lambda f: f.stat().st_mtime)
    return files[-1] if files else None


def main(argv: list[str] | None = None) -> int:
    settings = Settings.from_env()
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--progress", default="auto", help="progress JSONL of the running stream, or 'auto' (newest)")
    p.add_argument("--interval", type=float, default=5.0)
    p.add_argument("--duration", type=float, default=30.0)
    p.add_argument("--run-id", default=datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"))
    args = p.parse_args(argv)
    progress = newest_progress() if args.progress == "auto" else Path(args.progress)
    if progress is None:
        print("no progress JSONL found: start the stream first (tasks.py stream-start)")
        return 1
    LAG_DIR.mkdir(parents=True, exist_ok=True)
    out = LAG_DIR / f"{args.run_id}.jsonl"
    deadline = time.monotonic() + args.duration
    while True:
        rows = sample(settings, progress)
        with out.open("a", encoding="utf-8") as f:
            for row in rows:
                f.write(json.dumps(row) + "\n")
        print(" | ".join(f"{r['query']}: lag {r['total_lag']}" for r in rows), flush=True)
        if time.monotonic() >= deadline:
            break
        time.sleep(args.interval)
    print(f"lag samples: {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
