"""P5 evidence: one ``availableNow`` run of the session-intent stream on the fixture events.

Fixture keyspace only (D-25): ``CASSANDRA_KEYSPACE=ecommerce_fixture`` (``tasks.py stream-once`` sets it); the script
refuses the lake keyspace. Steps: remember the topics' latest offsets -> empty the fixture ``session_intent_v2`` ->
replay the fixture events to ``ecommerce.replay`` -> run the stream once from those offsets with a fresh checkpoint
directory (D-26) -> read the rows back -> write ``evidence/commands/p5-stream-once-<run_id>.txt`` (script-generated).
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

from adaptive_recommender.common.config import LAKE_KEYSPACE, Settings
from adaptive_recommender.streaming.kafka_util import latest_offsets_json
from adaptive_recommender.streaming.progress import read_progress
from adaptive_recommender.streaming.replay_producer import replay_events
from adaptive_recommender.streaming.stream_events import run_stream

EVIDENCE = Path("evidence/commands")


def fixture_rows(settings: Settings) -> list[dict]:
    from cassandra.cluster import Cluster

    cluster = Cluster([settings.cassandra_host], port=settings.cassandra_port, connect_timeout=10.0)
    try:
        session = cluster.connect(settings.cassandra_keyspace)
        rows = session.execute("SELECT * FROM session_intent_v2")
        return sorted(({k: (v.isoformat() if hasattr(v, "isoformat") else v) for k, v in r._asdict().items()}
                       for r in rows), key=lambda r: (r["user_key"], r["user_session"], r["category_key"], r["window_start"]))
    finally:
        cluster.shutdown()


def truncate_fixture_intent(settings: Settings) -> None:
    from cassandra.cluster import Cluster

    cluster = Cluster([settings.cassandra_host], port=settings.cassandra_port, connect_timeout=10.0)
    try:
        cluster.connect(settings.cassandra_keyspace).execute("TRUNCATE session_intent_v2", timeout=60)
    finally:
        cluster.shutdown()


def main(argv: list[str] | None = None) -> int:
    settings = Settings.from_env()
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--input", default=settings.fixture_path)
    p.add_argument("--run-id", default=datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ"))
    args = p.parse_args(argv)
    if settings.cassandra_keyspace == LAKE_KEYSPACE:
        print(f"REFUSED: keyspace {LAKE_KEYSPACE} is the lake; set CASSANDRA_KEYSPACE=ecommerce_fixture", file=sys.stderr)
        return 2
    topics = [settings.kafka_topic_replay, settings.kafka_topic_live]
    start = latest_offsets_json(settings.kafka_bootstrap_servers, topics)
    truncate_fixture_intent(settings)
    sent = replay_events(args.input, rate=0, settings=settings, manifest_dir=Path("data/generated/manifests"))
    manifest = run_stream(settings, once=True, run_id=args.run_id, checkpoint_run=args.run_id, starting_offsets=start)
    rows = fixture_rows(settings)
    progress = read_progress(manifest["progress_jsonl"])
    lines = [
        f"# P5 stream --once on the fixture   run_id={args.run_id}   keyspace={settings.cassandra_keyspace}",
        f"replayed events sent: {sent['events_sent']} (failed {sent['events_failed']}) from {args.input} to {settings.kafka_topic_replay}",
        f"starting offsets (latest before the replay): {start}",
        f"stream: mode={manifest['mode']} watermark={manifest['watermark']} window={manifest['window']} state_store={manifest['state_store']}",
        f"checkpoint: {manifest['checkpoint_root']}/{manifest['checkpoint_run']}/<query>",
        f"session_intent_v2 rows written by the sink: {manifest['intents_written']} in {manifest['batches_written']} batch(es); rows read back: {len(rows)}",
        f"intent queries (D-28, one per topic, own watermark and checkpoint): {json.dumps(manifest['queries'], sort_keys=True)}",
        f"latency parquet files: {manifest['latency_parquet_files']} (one per micro-batch that wrote rows)",
        f"DLQ messages added: {manifest['dlq_messages_added']} (topic {manifest['dlq_topic']}, total {manifest['dlq_messages_total']})",
        f"progress JSONL: {manifest['progress_jsonl']} ({len(progress)} lines); latency parquet dir: {manifest['latency_dir']}",
        f"latency note: {manifest['latency_note']}",
        "", "session_intent_v2 rows:",
        *[json.dumps(r, sort_keys=True) for r in rows],
        "", "progress lines (summary):", *[json.dumps(x, sort_keys=True) for x in progress[-6:]],
    ]
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    out = EVIDENCE / f"p5-stream-once-{args.run_id}.txt"
    out.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines))
    print(f"evidence: {out}")
    return 0 if rows else 1


if __name__ == "__main__":
    raise SystemExit(main())
