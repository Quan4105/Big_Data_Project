"""Structured Streaming job (Plan 2 D-09, P5-T1/T2): Kafka -> validation -> windowed session intent -> Cassandra.

Queries (own checkpoint each, names fixed; D-28):

* ``session_intent_live`` (topic ``ecommerce.live``) and ``session_intent_replay`` (topic ``ecommerce.replay``): valid
  events -> watermark -> ``dropDuplicatesWithinWatermark(event_id)`` -> ``user_key`` / ``category_key`` / ``weight`` ->
  tumbling window ``STREAM_WINDOW`` grouped by ``(user_key, user_session, category_key, window)`` -> update mode ->
  ``foreachBatch`` -> ``session_intent_v2``. Same transform and sink, but each query has its own watermark and
  checkpoint: live events (2026 event times) must not make replayed 2019 events "late".
* ``dlq``: invalid events of both topics -> native Kafka sink on ``ecommerce.dlq`` (no watermark, one query).

State store: RocksDB. Trigger: ``processingTime=STREAM_TRIGGER`` (service) or ``availableNow`` (``--once``).
Per micro-batch the sink also appends latency rows to ``data/generated/metrics/stream_latency/<run_id>/``.

**Latency limitation (report note):** ``latency_ms = processed_time - max_ingest_time`` is the latency of the *freshest
event in each updated window row* (ingest -> state row written), not of every individual event; earlier events of the
same micro-batch wait less than one more trigger interval.
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping

from pyspark.sql import Column, DataFrame, functions as F

from adaptive_recommender.batch.run_sample import EVENT_SCHEMA, EVENT_TYPES
from adaptive_recommender.common.config import Settings
from adaptive_recommender.common.keys import UNKNOWN_SESSION
from adaptive_recommender.common.scoring import load_ranking_config
from adaptive_recommender.common.spark import build_spark

ROCKSDB_PROVIDER = "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"
CASSANDRA_FORMAT = "org.apache.spark.sql.cassandra"
INTENT_TABLE = "session_intent_v2"
QUERY_INTENT_PREFIX, QUERY_DLQ = "session_intent", "dlq"
LATENCY_DIR = Path("data/generated/metrics/stream_latency")
PROGRESS_DIR = Path("data/generated/metrics/stream_progress")  # also used by progress.py


# ------------------------------------------------------------------ pure column builders (mirror common/keys.py)
def user_key_col() -> Column:
    """D-06: user id, else ``anon:<user_session>``, else NULL."""
    return (F.when(F.length("user_id") > 0, F.col("user_id"))
            .when(F.length("user_session") > 0, F.concat(F.lit("anon:"), F.col("user_session"))))


def category_key_col() -> Column:
    """D-05: category_code, else ``cid:<category_id>``, else NULL."""
    return (F.when(F.length("category_code") > 0, F.col("category_code"))
            .when(F.col("category_id").isNotNull(), F.concat(F.lit("cid:"), F.col("category_id").cast("string"))))


def session_key_col() -> Column:
    return F.when(F.length("user_session") > 0, F.col("user_session")).otherwise(F.lit(UNKNOWN_SESSION))


def weight_col(weights: Mapping[str, float]) -> Column:
    """``config/ranking.json:session_weights`` as a map lookup (unknown event types weigh 0)."""
    pairs = [x for k, v in sorted(weights.items()) for x in (F.lit(k), F.lit(float(v)))]
    return F.coalesce(F.create_map(*pairs)[F.col("event_type")], F.lit(0.0))


# ------------------------------------------------------------------ transformations (shared by the job and the tests)
def parse_events(raw: DataFrame) -> DataFrame:
    """``raw`` has ``value`` (bytes or string) plus ``topic``, ``partition``, ``offset``, ``timestamp`` (Kafka columns)."""
    text = F.col("value").cast("string")
    return (raw.select(text.alias("raw_value"), F.from_json(text, EVENT_SCHEMA).alias("data"),
                       # get_json_object(..., '$') is NULL for text that is not JSON at all
                       F.get_json_object(text, "$").isNull().alias("not_json"),
                       F.col("topic").alias("source_topic"), F.col("partition"), F.col("offset"),
                       F.col("timestamp").alias("kafka_timestamp"))
            .select("raw_value", "not_json", "source_topic", "partition", "offset", "kafka_timestamp", "data.*",
                    F.col("data").isNull().alias("data_null")))


def classify(parsed: DataFrame, skew_seconds: float) -> DataFrame:
    """Add ``user_key``, ``category_key``, ``session_key`` and ``quality_error`` (NULL = valid).

    ``event_time`` may be at most ``skew_seconds`` ahead of ``ingest_time`` (the API accepts 5 s of clock skew)."""
    df = (parsed.withColumn("user_key", user_key_col()).withColumn("category_key", category_key_col())
          .withColumn("session_key", session_key_col()))
    ahead = F.col("event_time").cast("double") - F.col("ingest_time").cast("double")
    error = (
        F.when(F.col("not_json") | F.col("data_null"), "unparseable_json")
        .when(F.col("schema_version").isNull() | (F.col("schema_version") != 1), "invalid_schema_version")
        .when(F.col("event_id").isNull() | (F.length(F.trim(F.col("event_id"))) == 0), "missing_event_id")
        .when(F.col("event_time").isNull(), "missing_event_time")
        .when(F.col("ingest_time").isNull(), "missing_ingest_time")
        .when(F.col("event_source").isNull() | (F.length(F.trim(F.col("event_source"))) == 0), "missing_event_source")
        .when(F.col("event_type").isNull() | ~F.col("event_type").isin(*EVENT_TYPES), "invalid_event_type")
        .when(F.col("product_id").isNull() | (F.col("product_id") <= 0), "invalid_product_id")
        .when(F.col("price").isNotNull() & (F.col("price") < 0), "negative_price")
        .when(ahead > F.lit(float(skew_seconds)), "event_time_after_ingest_time")
        .when(F.col("user_key").isNull(), "missing_user_key")
        .when(F.col("category_key").isNull(), "missing_category_key")
    )
    return df.withColumn("quality_error", error)


def build_valid_stream(classified: DataFrame, watermark: str, weights: Mapping[str, float]) -> DataFrame:
    """Valid rows -> watermark -> de-duplicate ``event_id`` within the watermark -> ``weight``."""
    return (classified.where(F.col("quality_error").isNull())
            .withWatermark("event_time", watermark)
            .dropDuplicatesWithinWatermark(["event_id"])
            .withColumn("weight", weight_col(weights)))


def aggregate_windows(valid: DataFrame, window: str) -> DataFrame:
    """Tumbling event-time windows per (user_key, user_session, category_key) - the ``session_intent_v2`` rows."""
    return (valid.groupBy("user_key", F.col("session_key").alias("user_session"), "category_key",
                          F.window("event_time", window).alias("w"))
            .agg(F.sum("weight").alias("raw_score"), F.count(F.lit(1)).cast("int").alias("event_count"),
                 F.max("event_time").alias("last_event_time"), F.max("ingest_time").alias("max_ingest_time"))
            .select("user_key", "user_session", "category_key", F.col("w.start").alias("window_start"),
                    "raw_score", "event_count", "last_event_time", "max_ingest_time"))


def dlq_records(classified: DataFrame) -> DataFrame:
    """Invalid rows as Kafka records: key = event_id or ``topic:partition:offset``, value = the DLQ JSON."""
    position = F.concat_ws(":", F.col("source_topic"), F.col("partition").cast("string"), F.col("offset").cast("string"))
    key = F.when(F.length(F.trim(F.col("event_id"))) > 0, F.col("event_id")).otherwise(position)
    detected = F.date_format(F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss.SSSXXX")
    value = F.to_json(F.struct(F.col("raw_value"), F.col("quality_error"), F.col("source_topic"), F.col("partition"),
                               F.col("offset"), detected.alias("detected_at")))
    return classified.where(F.col("quality_error").isNotNull()).select(key.alias("key"), value.alias("value"))


# ------------------------------------------------------------------ sinks
def intent_query_name(topic: str, settings: Settings) -> str:
    """``session_intent_live`` / ``session_intent_replay`` (D-28); other topics get their sanitized name."""
    if topic == settings.kafka_topic_live:
        return f"{QUERY_INTENT_PREFIX}_live"
    if topic == settings.kafka_topic_replay:
        return f"{QUERY_INTENT_PREFIX}_replay"
    return f"{QUERY_INTENT_PREFIX}_" + "".join(c if c.isalnum() else "_" for c in topic)


def make_intent_sink(keyspace: str, run_id: str, latency_dir: Path, counters: dict[str, int], query: str = QUERY_INTENT_PREFIX):
    """``foreachBatch`` body: stamp ``processed_time``, upsert into Cassandra, append latency rows (no collect).
    The latency rows carry the query name; one Parquet file per batch (``coalesce(1)``, P5A-C3)."""

    def sink(batch_df: DataFrame, batch_id: int) -> None:
        t_start = time.monotonic()
        stamp = datetime.now(timezone.utc)
        # Persist first: the batch plan (Kafka read + state store update) must be evaluated exactly once.
        out = batch_df.withColumn("processed_time", F.lit(stamp)).persist()
        try:
            rows = out.count()
            t_count = time.monotonic()
            if rows == 0:
                return
            (out.select("user_key", "user_session", "category_key", "window_start", "raw_score", "event_count",
                        "last_event_time", "max_ingest_time", "processed_time")
             .write.format(CASSANDRA_FORMAT).options(keyspace=keyspace, table=INTENT_TABLE).mode("append").save())
            t_cassandra = time.monotonic()
            latency = out.select(
                F.lit(run_id).alias("run_id"), F.lit(query).alias("query"), F.lit(int(batch_id)).alias("batch_id"),
                "user_key", "user_session",
                "category_key", "window_start", "max_ingest_time", "processed_time",
                ((F.col("processed_time").cast("double") - F.col("max_ingest_time").cast("double")) * 1000.0)
                .alias("latency_ms"))
            latency_dir.mkdir(parents=True, exist_ok=True)
            latency.coalesce(1).write.mode("append").parquet(str(latency_dir))
            t_end = time.monotonic()
            counters["intents_written"] += rows
            counters["batches"] += 1
            # per-phase timings of the sink (s): evaluate the batch / Cassandra write / latency Parquet
            print("[sink] " + json.dumps({"query": query, "batch_id": int(batch_id), "rows": rows,
                                          "evaluate_s": round(t_count - t_start, 2),
                                          "cassandra_s": round(t_cassandra - t_count, 2),
                                          "latency_parquet_s": round(t_end - t_cassandra, 2)}), flush=True)
        finally:
            out.unpersist()

    return sink


# ------------------------------------------------------------------ job
def checkpoint_path(root: str, query: str, checkpoint_run: str | None) -> str:
    """``<root>/<query>`` for the service; ``<root>/<checkpoint_run>/<query>`` for a fresh e2e run (D-26)."""
    base = str(root).rstrip("/\\")
    return f"{base}/{checkpoint_run}/{query}" if checkpoint_run else f"{base}/{query}"


def offsets_for(starting_offsets: str, topics: str) -> str:
    """``earliest`` / ``latest`` pass through; a per-partition JSON is narrowed to the subscribed topics, because the Kafka
    source asserts that the JSON names exactly the partitions it is assigned."""
    text = starting_offsets.strip()
    if not text.startswith("{"):
        return starting_offsets
    wanted = {t.strip() for t in topics.split(",") if t.strip()}
    return json.dumps({t: parts for t, parts in json.loads(text).items() if t in wanted})


def read_kafka(spark: Any, bootstrap: str, topics: str, starting_offsets: str, max_offsets: int):
    starting_offsets = offsets_for(starting_offsets, topics)
    return (spark.readStream.format("kafka").option("kafka.bootstrap.servers", bootstrap)
            .option("subscribe", topics).option("startingOffsets", starting_offsets)
            .option("failOnDataLoss", "false").option("maxOffsetsPerTrigger", max_offsets).load())


def run_stream(settings: Settings | None = None, *, once: bool = True, run_id: str | None = None,
               checkpoint_run: str | None = None, starting_offsets: str | None = None,
               timeout_seconds: int | None = None, bootstrap_servers: str | None = None,
               input_topics: str | None = None, dlq_topic: str | None = None, checkpoint_root: str | None = None,
               watermark: str | None = None, window: str | None = None) -> dict[str, Any]:
    """Start both queries and wait. ``once``: ``availableNow`` and return when the backlog is processed.
    ``starting_offsets``: default ``earliest`` for ``--once``, ``latest`` for the service; only used for a new checkpoint."""
    settings = settings or Settings.from_env()
    bootstrap = bootstrap_servers or settings.kafka_bootstrap_servers
    topics = input_topics or settings.stream_input_topics
    dlq = dlq_topic or settings.kafka_topic_dlq
    root = checkpoint_root or settings.checkpoint_root
    watermark = watermark or settings.stream_watermark
    window = window or settings.stream_window
    starting_offsets = starting_offsets or ("earliest" if once else "latest")
    started_at = datetime.now(timezone.utc)
    started_clock = time.monotonic()
    run_id = run_id or started_at.strftime("%Y%m%dT%H%M%S%fZ")
    config = load_ranking_config(settings.ranking_config_path)

    from adaptive_recommender.common.kafka_topics import require_topics
    from adaptive_recommender.streaming.kafka_util import topic_message_count
    from adaptive_recommender.streaming.progress import make_listener

    require_topics(bootstrap, [*topics.split(","), dlq])  # topics are created only by kafka-init (D-15)
    dlq_before = topic_message_count(bootstrap, dlq)

    spark = build_spark("adaptive-recommender-stream", settings, packages=("kafka", "cassandra"), extra_conf={
        "spark.sql.streaming.stateStore.providerClass": ROCKSDB_PROVIDER,
        "spark.sql.streaming.noDataMicroBatches.enabled": "true",
    })
    progress_path = PROGRESS_DIR / f"{run_id}.jsonl"
    spark.streams.addListener(make_listener(progress_path, run_id))
    latency_dir = LATENCY_DIR / run_id

    max_offsets = settings.stream_max_offsets_per_trigger
    skew = settings.clock_skew_tolerance_s

    def trigger(writer: Any) -> Any:
        return writer.trigger(availableNow=True) if once else writer.trigger(processingTime=settings.stream_trigger)

    topic_list = [t.strip() for t in topics.split(",") if t.strip()]
    counters: dict[str, dict[str, int]] = {}
    queries = []
    for topic in topic_list:  # one aggregation query per input topic (D-28): own watermark, own checkpoint
        name = intent_query_name(topic, settings)
        counters[name] = {"intents_written": 0, "batches": 0}
        # a started streaming query keeps the conf it was planned with, so each query gets its own partition count
        spark.conf.set("spark.sql.shuffle.partitions", str(
            settings.stream_live_shuffle_partitions if topic == settings.kafka_topic_live else settings.spark_shuffle_partitions))
        intent_df = aggregate_windows(build_valid_stream(
            classify(parse_events(read_kafka(spark, bootstrap, topic, starting_offsets, max_offsets)), skew),
            watermark, config.session_weights), window)
        queries.append(trigger(
            intent_df.writeStream.queryName(name).outputMode("update")
            .foreachBatch(make_intent_sink(settings.cassandra_keyspace, run_id, latency_dir, counters[name], name))
            .option("checkpointLocation", checkpoint_path(root, name, checkpoint_run))).start())
    dlq_df = dlq_records(classify(parse_events(read_kafka(spark, bootstrap, topics, starting_offsets, max_offsets)), skew))
    queries.append(trigger(
        dlq_df.writeStream.queryName(QUERY_DLQ).format("kafka").option("kafka.bootstrap.servers", bootstrap)
        .option("topic", dlq).option("checkpointLocation", checkpoint_path(root, QUERY_DLQ, checkpoint_run))).start())

    try:
        if once:
            for q in queries:
                q.awaitTermination()
        else:
            spark.streams.awaitAnyTermination(timeout_seconds)
    finally:
        for q in queries:
            if q.isActive:
                q.stop()
    elapsed = round(time.monotonic() - started_clock, 3)
    dlq_after = topic_message_count(bootstrap, dlq)
    spark.stop()

    manifest = {
        "run_id": run_id, "status": "COMPLETED", "mode": "availableNow" if once else "processingTime",
        "input_topics": topics, "dlq_topic": dlq, "watermark": watermark, "window": window,
        "starting_offsets": starting_offsets, "checkpoint_root": root, "checkpoint_run": checkpoint_run,
        "keyspace": settings.cassandra_keyspace, "table": INTENT_TABLE, "state_store": "rocksdb",
        "queries": {name: dict(c) for name, c in counters.items()},
        "intents_written": sum(c["intents_written"] for c in counters.values()),
        "batches_written": sum(c["batches"] for c in counters.values()),
        "latency_parquet_files": len(list(latency_dir.glob("*.parquet"))) if latency_dir.is_dir() else 0,
        "dlq_messages_added": dlq_after - dlq_before, "dlq_messages_total": dlq_after,
        "progress_jsonl": str(progress_path), "latency_dir": str(latency_dir),
        "latency_note": "latency_ms = processed_time - max_ingest_time: freshest event per updated window row",
        "elapsed_seconds": elapsed, "started_at": started_at.isoformat(), "finished_at": datetime.now(timezone.utc).isoformat(),
    }
    manifest_path = settings.manifest_dir() / f"streaming-{run_id}.json"
    manifest_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return manifest


def run_stream_pipeline(bootstrap_servers: str | None = None, input_topics: str | None = None,
                        dlq_topic: str | None = None, cassandra_host: str | None = None,
                        cassandra_port: int | None = None, checkpoint_dir: Path | str | None = None,
                        watermark: str | None = None, once: bool = True, timeout_seconds: int | None = None,
                        starting_offsets: str = "earliest", settings: Settings | None = None) -> dict[str, Any]:
    """Compatibility wrapper for the fixture e2e (``scripts/run_g2_e2e.py``): same arguments as before."""
    settings = settings or Settings.from_env()
    overrides = {k: v for k, v in (("cassandra_host", cassandra_host), ("cassandra_port", cassandra_port)) if v}
    settings = dataclasses.replace(settings, **overrides)
    return run_stream(settings, once=once, starting_offsets=starting_offsets, timeout_seconds=timeout_seconds,
                      bootstrap_servers=bootstrap_servers, input_topics=input_topics, dlq_topic=dlq_topic,
                      checkpoint_root=str(checkpoint_dir) if checkpoint_dir else None, watermark=watermark)


def main(argv: list[str] | None = None) -> int:
    settings = Settings.from_env()
    p = argparse.ArgumentParser(description="Structured Streaming: Kafka -> session_intent_v2 (+ DLQ)")
    p.add_argument("--once", action="store_true", help="availableNow: process the backlog and exit")
    p.add_argument("--run-id", default=None)
    p.add_argument("--checkpoint-run", default=None, help="fresh checkpoint dir <CHECKPOINT_ROOT>/<id>/<query> (D-26)")
    p.add_argument("--starting-offsets", default=None, help="earliest | latest | JSON (default: earliest with --once, else latest)")
    p.add_argument("--timeout", type=int, default=None, help="stop the service after N seconds")
    p.add_argument("--bootstrap-servers", default=settings.kafka_bootstrap_servers)
    p.add_argument("--topics", default=settings.stream_input_topics)
    p.add_argument("--dlq-topic", default=settings.kafka_topic_dlq)
    p.add_argument("--watermark", default=None, help="watermark delay for both intent queries, e.g. '2 minutes' (default: STREAM_WATERMARK, 10 minutes); P7 B7")
    args = p.parse_args(argv)
    try:
        manifest = run_stream(settings, once=args.once, run_id=args.run_id, checkpoint_run=args.checkpoint_run,
                              starting_offsets=args.starting_offsets, timeout_seconds=args.timeout,
                              bootstrap_servers=args.bootstrap_servers, input_topics=args.topics, dlq_topic=args.dlq_topic,
                              watermark=args.watermark)
        print(json.dumps(manifest, indent=2))
        return 0
    except Exception as exc:  # noqa: BLE001
        print(f"ERROR: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
