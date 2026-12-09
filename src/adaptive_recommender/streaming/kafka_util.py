"""Small Kafka helpers for the stream job and the evidence scripts (kafka-python, no consumer group)."""

from __future__ import annotations

from typing import Any


def topic_offsets(bootstrap_servers: str, topic: str) -> dict[int, tuple[int, int]]:
    """``{partition: (earliest, latest)}`` for a topic; empty when the topic does not exist."""
    from kafka import KafkaConsumer, TopicPartition

    consumer = KafkaConsumer(bootstrap_servers=[s.strip() for s in bootstrap_servers.split(",")],
                             request_timeout_ms=10000, api_version_auto_timeout_ms=5000)
    try:
        partitions = consumer.partitions_for_topic(topic) or set()
        tps = [TopicPartition(topic, p) for p in sorted(partitions)]
        if not tps:
            return {}
        begin, end = consumer.beginning_offsets(tps), consumer.end_offsets(tps)
        return {tp.partition: (begin[tp], end[tp]) for tp in tps}
    finally:
        consumer.close()


def topic_message_count(bootstrap_servers: str, topic: str) -> int:
    """Messages currently retained in the topic (sum of latest - earliest over its partitions)."""
    return sum(end - begin for begin, end in topic_offsets(bootstrap_servers, topic).values())


def latest_offsets_json(bootstrap_servers: str, topics: list[str]) -> str:
    """Spark ``startingOffsets`` JSON that means "latest" for every partition of every topic."""
    import json

    spec: dict[str, Any] = {}
    for topic in topics:
        spec[topic] = {str(p): end for p, (_, end) in topic_offsets(bootstrap_servers, topic).items()}
    return json.dumps(spec)
