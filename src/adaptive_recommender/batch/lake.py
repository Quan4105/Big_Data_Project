"""Iceberg table names, DDL and small helpers shared by the P3 batch jobs (Plan 2 D-02).

Tables live in the Hadoop catalog ``lake`` (``LAKE_WAREHOUSE`` on HDFS; a ``file://``
warehouse in tests). ``LakeTables(prefix="t1_")`` maps every namespace to
``t1_<namespace>`` so tests can use isolated tables in one warehouse.
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

from adaptive_recommender.common.provenance import collect_provenance

EVIDENCE_BATCH = Path("evidence/batch")
PARQUET_ZSTD = {"write.format.default": "parquet", "write.parquet.compression-codec": "zstd"}


def new_run_id() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def utc_now() -> datetime:
    return datetime.now(timezone.utc).replace(microsecond=0)


@dataclass(frozen=True)
class LakeTables:
    catalog: str = "lake"
    prefix: str = ""

    def ns(self, name: str) -> str:
        return f"{self.catalog}.{self.prefix}{name}"

    @property
    def bronze(self) -> str:
        return f"{self.ns('bronze')}.rees46_events"

    @property
    def silver(self) -> str:
        return f"{self.ns('silver')}.events"

    @property
    def invalid(self) -> str:
        return f"{self.ns('quality')}.invalid_events"

    @property
    def checks(self) -> str:
        return f"{self.ns('quality')}.check_results"

    def gold(self, name: str) -> str:
        return f"{self.ns('gold')}.{name}"

    def scratch(self, name: str) -> str:
        return f"{self.ns('scratch')}.{name}"


def _props(props: dict[str, str]) -> str:
    return ", ".join(f"'{k}'='{v}'" for k, v in props.items())


def ensure_namespaces(spark, tables: LakeTables, names: Iterable[str]) -> None:
    for n in names:
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {tables.ns(n)}")


def table_exists(spark, name: str) -> bool:
    try:
        spark.table(name).schema  # noqa: B018 - resolves the table
        return True
    except Exception:  # AnalysisException (NoSuchTable) - catalog-specific subclass
        return False


def create_bronze(spark, tables: LakeTables) -> None:
    ensure_namespaces(spark, tables, ["bronze"])
    cols = ", ".join(f"`{c}` string" for c in ("event_time", "event_type", "product_id", "category_id",
                                                "category_code", "brand", "price", "user_id", "user_session"))
    # distribution none: each CSV split writes its own file into the single _source_file
    # partition (hash distribution would funnel a whole month through one task).
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {tables.bronze} ({cols}, _source_file string, _ingested_at timestamp, "
        f"_job_id string) USING iceberg PARTITIONED BY (_source_file) "
        f"TBLPROPERTIES ({_props({**PARQUET_ZSTD, 'write.distribution-mode': 'none'})})")


SILVER_COLUMNS = (
    "event_id string",  # not-null is enforced by the quality gate (Spark writes nullable sha2)
    "event_time timestamp", "event_type string", "product_id bigint",
    "category_id bigint", "category_code string", "category_key string", "brand string", "price double",
    "user_id string", "user_session string", "dup_ordinal int", "exact_duplicate boolean",
    "sample_bucket int", "event_date date", "event_hour int", "month int", "_source_file string",
    "_silver_run_id string",
)
SILVER_PROPS = {
    **PARQUET_ZSTD,
    "write.target-file-size-bytes": str(256 * 1024 * 1024),
    # Shuffle bytes per write task for the range distribution; smaller than the target file
    # size so each day is split into several bucket ranges (file-level bucket pruning).
    "write.spark.advisory-partition-size-bytes": str(64 * 1024 * 1024),
}


def create_silver(spark, tables: LakeTables) -> None:
    ensure_namespaces(spark, tables, ["silver"])
    spark.sql(f"CREATE TABLE IF NOT EXISTS {tables.silver} ({', '.join(SILVER_COLUMNS)}) USING iceberg "
              f"PARTITIONED BY (days(event_time)) TBLPROPERTIES ({_props(SILVER_PROPS)})")
    # Sets write.distribution-mode=range + the sort order (Iceberg SQL extension).
    spark.sql(f"ALTER TABLE {tables.silver} WRITE ORDERED BY sample_bucket, user_id, event_time")


def create_quality(spark, tables: LakeTables) -> None:
    ensure_namespaces(spark, tables, ["quality"])
    raw = ", ".join(f"`{c}` string" for c in ("event_time", "event_type", "product_id", "category_id",
                                               "category_code", "brand", "price", "user_id", "user_session"))
    spark.sql(f"CREATE TABLE IF NOT EXISTS {tables.invalid} ({raw}, reason string, reasons array<string>, "
              f"sample_bucket int, _source_file string, _silver_run_id string, detected_at timestamp) "
              f"USING iceberg PARTITIONED BY (_source_file) TBLPROPERTIES ({_props(PARQUET_ZSTD)})")
    spark.sql(f"CREATE TABLE IF NOT EXISTS {tables.checks} (run_id string, layer string, `check` string, "
              f"status string, observed string, threshold string, checked_at timestamp, check_run_id string) "
              f"USING iceberg TBLPROPERTIES ({_props(PARQUET_ZSTD)})")


def snapshots(spark, table: str) -> list[dict[str, Any]]:
    rows = spark.sql(f"SELECT committed_at, snapshot_id, parent_id, operation, summary FROM {table}.snapshots "
                     f"ORDER BY committed_at").collect()
    keep = ("added-records", "deleted-records", "total-records", "added-data-files", "deleted-data-files",
            "total-data-files", "added-files-size", "total-files-size", "changed-partition-count")
    return [{"committed_at": r["committed_at"].isoformat() if r["committed_at"] else None,
             "snapshot_id": r["snapshot_id"], "parent_id": r["parent_id"], "operation": r["operation"],
             "summary": {k: r["summary"].get(k) for k in keep if r["summary"] and k in r["summary"]}}
            for r in rows]


def history(spark, table: str) -> list[dict[str, Any]]:
    rows = spark.sql(f"SELECT made_current_at, snapshot_id, parent_id, is_current_ancestor FROM {table}.history "
                     f"ORDER BY made_current_at").collect()
    return [{"made_current_at": r["made_current_at"].isoformat(), "snapshot_id": r["snapshot_id"],
             "parent_id": r["parent_id"], "is_current_ancestor": r["is_current_ancestor"]} for r in rows]


def write_manifest(name: str, payload: dict[str, Any], out_dir: Path = EVIDENCE_BATCH) -> Path:
    """Write ``out_dir/<name>.json`` with provenance; returns the path."""
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / f"{name}.json"
    body = {"provenance": collect_provenance(), **payload}
    path.write_text(json.dumps(body, indent=2, default=str) + "\n", encoding="utf-8")
    return path


class Stopwatch:
    def __init__(self) -> None:
        self.start = time.monotonic()
        self.marks: dict[str, float] = {}
        self._last = self.start

    def lap(self, name: str) -> float:
        now = time.monotonic()
        self.marks[name] = round(now - self._last, 1)
        self._last = now
        print(f"  [{name}] {self.marks[name]} s", flush=True)
        return self.marks[name]

    @property
    def total(self) -> float:
        return round(time.monotonic() - self.start, 1)


def lake_job_conf(extra: dict[str, str] | None = None) -> dict[str, str]:
    """Spark settings common to every lake job (timestamps never raise; non-ANSI casts)."""
    conf = {"spark.sql.legacy.timeParserPolicy": "CORRECTED", "spark.sql.ansi.enabled": "false",
            # Iceberg's Arrow-based vectorized Parquet reader crashed the Debian OpenJDK 17.0.21.1 JVM
            # (SIGSEGV in shaded Arrow BufferLedger, C1 ShouldNotReachHere) on the 42M-row Bronze scan
            # (evidence/logs/hs_err_silver10_attempt{1,2}.log); the row-based reader is slower but stable.
            "spark.sql.iceberg.vectorization.enabled": "false"}
    conf.update(extra or {})
    return conf


def build_lake_spark(app_name: str, settings=None, packages=("iceberg",), extra_conf: dict | None = None):
    from adaptive_recommender.common.config import Settings
    from adaptive_recommender.common.spark import build_spark

    return build_spark(app_name, settings or Settings.from_env(), packages=packages,
                       extra_conf=lake_job_conf(extra_conf))


def load_profile(path: str | Path) -> dict[str, Any]:
    return json.loads(Path(path).read_text(encoding="utf-8"))


DEFAULT_PROFILE = Path("evidence/dataset/profile-20261130T023521Z.json")
