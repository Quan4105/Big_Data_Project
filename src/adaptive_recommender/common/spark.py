"""One helper that builds every SparkSession (Plan 2 §3.3, P1-T5).

``spark_conf`` is pure (no pyspark import) so the configuration is unit-testable on a
host without Spark; ``build_spark`` applies it.

Package coordinates (Maven):
- Kafka source/sink: matches the installed pyspark version (fixes the old hard-coded 3.5.0).
- Iceberg and Cassandra connector versions are the Plan 2 choices; they are resolved and
  verified the first time the spark-runner image runs (P1-T1/P1-T7), and recorded in
  ``docs/environment.md``.
"""

from __future__ import annotations

from typing import Any, Iterable

from .config import Settings

ICEBERG_RUNTIME = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1"
CASSANDRA_CONNECTOR = "com.datastax.spark:spark-cassandra-connector_2.12:3.5.1"
KNOWN_PACKAGES = ("kafka", "iceberg", "cassandra")


def kafka_package(pyspark_version: str) -> str:
    return f"org.apache.spark:spark-sql-kafka-0-10_2.12:{pyspark_version}"


def spark_conf(
    settings: Settings,
    packages: Iterable[str] = (),
    pyspark_version: str | None = None,
) -> dict[str, str]:
    """Return the Spark configuration for ``settings`` and the requested ``packages``.

    ``packages`` is a subset of ``KNOWN_PACKAGES``. ``pyspark_version`` is required only
    when ``"kafka"`` is requested; when None it is read from the installed pyspark.
    """
    wanted = list(dict.fromkeys(packages))
    unknown = [p for p in wanted if p not in KNOWN_PACKAGES]
    if unknown:
        raise ValueError(f"Unknown Spark package names {unknown}; expected a subset of {KNOWN_PACKAGES}")

    conf: dict[str, str] = {
        "spark.master": settings.spark_master,
        "spark.driver.memory": settings.spark_driver_memory,
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.shuffle.partitions": str(settings.spark_shuffle_partitions),
        # HDFS replication is chosen by the client; match the single-DataNode cluster.
        "spark.hadoop.dfs.replication": str(settings.hdfs_replication),
    }

    coords: list[str] = []
    if "kafka" in wanted:
        if pyspark_version is None:
            import pyspark  # local import keeps spark_conf testable without pyspark

            pyspark_version = pyspark.__version__
        coords.append(kafka_package(pyspark_version))
    if "iceberg" in wanted:
        coords.append(ICEBERG_RUNTIME)
        cat = f"spark.sql.catalog.{settings.lake_catalog}"
        conf.update(
            {
                "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
                cat: "org.apache.iceberg.spark.SparkCatalog",
                f"{cat}.type": "hadoop",
                f"{cat}.warehouse": settings.lake_warehouse,
            }
        )
    if "cassandra" in wanted:
        coords.append(CASSANDRA_CONNECTOR)
        conf.update(
            {
                "spark.cassandra.connection.host": settings.cassandra_host,
                "spark.cassandra.connection.port": str(settings.cassandra_port),
            }
        )
    if coords:
        conf["spark.jars.packages"] = ",".join(coords)
    return conf


def build_spark(
    app_name: str,
    settings: Settings | None = None,
    packages: Iterable[str] = (),
    extra_conf: dict[str, Any] | None = None,
):
    """Create (or reuse) a SparkSession configured from ``settings``."""
    from pyspark.sql import SparkSession

    settings = settings or Settings.from_env()
    conf = spark_conf(settings, packages)
    if extra_conf:
        conf.update({k: str(v) for k, v in extra_conf.items()})

    builder = SparkSession.builder.appName(app_name)
    for key, value in conf.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
