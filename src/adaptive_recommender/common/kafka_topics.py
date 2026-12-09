"""Kafka topic contract (D-15) and a fail-fast check used before producing/consuming.

Topics are created only by the ``kafka-init`` Compose service (see ``docker-compose.yml``).
Application code never creates topics; it calls :func:`require_topics` and stops with a
clear message when the broker is unreachable or a topic is missing.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping

from adaptive_recommender.common.config import Settings

# D-15. Keep in sync with the kafka-init command in docker-compose.yml.
REPLAY_PARTITIONS = 6
LIVE_PARTITIONS = 3
DLQ_PARTITIONS = 1

HINT = "Topics are created by the kafka-init service: run `python scripts/tasks.py up` (D-15)."


class KafkaTopicsError(RuntimeError):
    """Kafka is unreachable or required topics are missing/mis-sized."""


def expected_partitions(settings: Settings) -> dict[str, int]:
    return {
        settings.kafka_topic_replay: REPLAY_PARTITIONS,
        settings.kafka_topic_live: LIVE_PARTITIONS,
        settings.kafka_topic_dlq: DLQ_PARTITIONS,
    }


def missing_topics(existing: Iterable[str], required: Iterable[str]) -> list[str]:
    have = set(existing)
    wanted = {t.strip() for t in required if t and t.strip()}
    return sorted(wanted - have)


def partition_mismatches(actual: Mapping[str, int], expected: Mapping[str, int]) -> dict[str, tuple[int | None, int]]:
    """Return ``{topic: (actual, expected)}`` for every topic whose count differs."""
    return {t: (actual.get(t), n) for t, n in expected.items() if actual.get(t) != n}


def _split(bootstrap_servers: str) -> list[str]:
    return [s.strip() for s in bootstrap_servers.split(",") if s.strip()]


def describe_partitions(bootstrap_servers: str, timeout_ms: int = 10000) -> dict[str, int]:
    """Partition count per existing topic (internal topics excluded)."""
    from kafka import KafkaConsumer
    from kafka.errors import KafkaError

    try:
        consumer = KafkaConsumer(bootstrap_servers=_split(bootstrap_servers), request_timeout_ms=timeout_ms + 1000,
                                 api_version_auto_timeout_ms=timeout_ms)
    except KafkaError as exc:  # NoBrokersAvailable and friends
        raise KafkaTopicsError(f"Cannot reach Kafka at {bootstrap_servers}: {exc!r}. {HINT}") from exc
    try:
        topics = consumer.topics()
        return {t: len(consumer.partitions_for_topic(t) or ()) for t in topics if not t.startswith("__")}
    finally:
        consumer.close()


def require_topics(bootstrap_servers: str, topics: Iterable[str], timeout_ms: int = 10000) -> dict[str, int]:
    """Fail fast unless every topic exists. Returns the partition counts of ``topics``."""
    wanted = [t.strip() for t in topics if t and t.strip()]
    counts = describe_partitions(bootstrap_servers, timeout_ms)
    missing = missing_topics(counts, wanted)
    if missing:
        raise KafkaTopicsError(f"Missing Kafka topic(s) {', '.join(missing)} on {bootstrap_servers}. {HINT}")
    return {t: counts[t] for t in wanted}
