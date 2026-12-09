"""Single configuration path for every job, script, and the API (Plan 2 §3.3, P1-T5).

``Settings.from_env()`` reads environment variables (optionally pre-loaded from a
``.env`` file with :func:`load_dotenv`). Defaults target the Docker Compose network
(decision D-03: jobs run inside containers). Scripts run directly on a host set the
host overrides documented in ``.env.example`` (e.g. ``KAFKA_BOOTSTRAP_SERVERS=localhost:9092``).

This module is the only place where host names, ports, topic names, and storage roots
appear as literals. It imports nothing outside the standard library.
"""

from __future__ import annotations

import os
from dataclasses import asdict, dataclass, fields
from pathlib import Path
from typing import Any, Mapping

DATA_MODES = ("fixture", "sample", "full")
SAMPLE_NAMES = ("S1", "S10", "FULL")
LAKE_KEYSPACE = "ecommerce"  # lake serving data (P3 seed); the default
FIXTURE_KEYSPACE = "ecommerce_fixture"  # e2e-fixture, fixture seed, fixture API tests (D-25)


class ConfigError(ValueError):
    """Raised when an environment value is missing a required shape."""


@dataclass(frozen=True)
class Settings:
    # Data selection (D-12)
    data_mode: str = "fixture"
    sample_name: str = "S10"
    data_dir: str = "data/generated"  # local, git-ignored outputs (fixture Parquet, manifests)
    fixture_path: str = "data/sample/events.jsonl"

    # Kafka (D-15)
    kafka_bootstrap_servers: str = "kafka:29092"
    kafka_topic_replay: str = "ecommerce.replay"
    kafka_topic_live: str = "ecommerce.live"
    kafka_topic_dlq: str = "ecommerce.dlq"
    api_produce_to_kafka: bool = False

    # Cassandra
    cassandra_host: str = "cassandra"
    cassandra_port: int = 9042
    cassandra_keyspace: str = "ecommerce"

    # HDFS / lakehouse (D-02)
    hdfs_uri: str = "hdfs://namenode:8020"
    hdfs_replication: int = 1  # client-side; single DataNode in Compose
    lake_catalog: str = "lake"
    lake_warehouse: str = "hdfs://namenode:8020/warehouse"
    checkpoint_root: str = "hdfs://namenode:8020/checkpoints"
    model_root: str = "hdfs://namenode:8020/models"

    # Spark
    spark_master: str = "local[4]"
    spark_driver_memory: str = "5g"
    spark_shuffle_partitions: int = 32

    # Streaming (D-09)
    stream_trigger: str = "2 seconds"
    stream_watermark: str = "10 minutes"
    stream_window: str = "30 minutes"
    stream_max_offsets_per_trigger: int = 200000
    # The live query handles a few clicks per second: fewer shuffle partitions = fewer state-store files committed to
    # HDFS per micro-batch (measured: click -> state 12-17 s with 8, 8.4 s with 2). The replay/DLQ queries use SPARK_SHUFFLE_PARTITIONS.
    stream_live_shuffle_partitions: int = 1

    # Ranking (D-10)
    ranking_config_path: str = "config/ranking.json"
    demo_personas_path: str = "config/demo_personas.json"  # P12.6, written by scripts/select_personas.py

    # API ingest (Plan 2 section 3.5)
    clock_skew_tolerance_s: float = 5.0  # POST /events accepts event_time up to this far ahead of the server clock
    kafka_delivery_timeout_s: float = 2.0  # POST /events waits this long for the broker acknowledgement

    # ------------------------------------------------------------------ helpers
    @property
    def kafka_bootstrap_list(self) -> list[str]:
        return [s.strip() for s in self.kafka_bootstrap_servers.split(",") if s.strip()]

    @property
    def stream_input_topics(self) -> str:
        """Comma-separated topics the session-intent stream subscribes to."""
        return f"{self.kafka_topic_replay},{self.kafka_topic_live}"

    def checkpoint_path(self, name: str) -> str:
        return f"{self.checkpoint_root.rstrip('/')}/{name}"

    def manifest_dir(self) -> Path:
        return Path(self.data_dir) / "manifests"

    def as_dict(self) -> dict[str, Any]:
        return asdict(self)

    # ------------------------------------------------------------------ loading
    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> "Settings":
        """Build settings from ``environ`` (default ``os.environ``); unknown keys are ignored.

        Each field ``foo_bar`` is read from the variable ``FOO_BAR``. Empty values fall back
        to the default. ``API_PRODUCE_TO_KAFKA`` defaults to true when
        ``KAFKA_BOOTSTRAP_SERVERS`` is explicitly set (the pre-Plan-2 API behaviour).
        """
        env = os.environ if environ is None else environ
        values: dict[str, Any] = {}
        for f in fields(cls):
            raw = env.get(f.name.upper())
            if raw is None or raw.strip() == "":
                continue
            values[f.name] = _coerce(f.name, f.default, raw.strip())
        if "api_produce_to_kafka" not in values:
            values["api_produce_to_kafka"] = bool((env.get("KAFKA_BOOTSTRAP_SERVERS") or "").strip())
        settings = cls(**values)
        settings.validate()
        return settings

    def validate(self) -> None:
        if self.data_mode not in DATA_MODES:
            raise ConfigError(f"DATA_MODE must be one of {DATA_MODES}, got {self.data_mode!r}")
        if self.sample_name not in SAMPLE_NAMES:
            raise ConfigError(f"SAMPLE_NAME must be one of {SAMPLE_NAMES}, got {self.sample_name!r}")
        for name in ("cassandra_port", "hdfs_replication", "spark_shuffle_partitions", "stream_max_offsets_per_trigger"):
            if getattr(self, name) <= 0:
                raise ConfigError(f"{name.upper()} must be a positive integer, got {getattr(self, name)}")
        if not self.kafka_bootstrap_list:
            raise ConfigError("KAFKA_BOOTSTRAP_SERVERS must not be empty")
        topics = (self.kafka_topic_replay, self.kafka_topic_live, self.kafka_topic_dlq)
        if len(set(topics)) != 3:
            raise ConfigError(f"Kafka replay/live/dlq topics must be distinct, got {topics}")


_TRUE = {"1", "true", "yes", "on"}
_FALSE = {"0", "false", "no", "off"}


def _coerce(name: str, default: Any, raw: str) -> Any:
    if isinstance(default, bool):
        low = raw.lower()
        if low in _TRUE:
            return True
        if low in _FALSE:
            return False
        raise ConfigError(f"{name.upper()} must be a boolean (true/false), got {raw!r}")
    if isinstance(default, int):
        try:
            return int(raw)
        except ValueError as exc:
            raise ConfigError(f"{name.upper()} must be an integer, got {raw!r}") from exc
    if isinstance(default, float):
        try:
            return float(raw)
        except ValueError as exc:
            raise ConfigError(f"{name.upper()} must be a number, got {raw!r}") from exc
    return raw


def load_dotenv(path: str | Path = ".env", environ: dict[str, str] | None = None) -> dict[str, str]:
    """Load ``KEY=VALUE`` lines from ``path`` into ``environ`` without overriding existing keys.

    Supports blank lines, ``#`` comments, optional ``export`` prefix, and single/double
    quoted values. Returns the keys that were set. A missing file is not an error.
    """
    target = os.environ if environ is None else environ
    p = Path(path)
    if not p.is_file():
        return {}
    loaded: dict[str, str] = {}
    for line in p.read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            continue
        if stripped.startswith("export "):
            stripped = stripped[len("export "):].lstrip()
        key, _, value = stripped.partition("=")
        key, value = key.strip(), value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "\"'":
            value = value[1:-1]
        elif " #" in value:
            value = value.split(" #", 1)[0].rstrip()
        if key and key not in target:
            target[key] = value
            loaded[key] = value
    return loaded
