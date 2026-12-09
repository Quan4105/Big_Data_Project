#!/usr/bin/env python3
"""Iceberg + Cassandra connector probe (Plan 2 P3-T0, REVIEW-P1-1 C2).

Runs inside spark-runner: `python scripts/tasks.py lake-check` (needs `up`).

1. Builds Spark with the Iceberg runtime and spark-cassandra-connector from
   ``common/spark.py`` (Maven resolution into the ``ivy-cache`` volume).
2. Iceberg on the HDFS warehouse: create ``<catalog>.scratch.probe``, insert twice,
   select, read the ``.snapshots`` metadata table, time travel ``VERSION AS OF`` the
   first snapshot, then drop the table (PURGE).
3. Reads one Cassandra table through ``org.apache.spark.sql.cassandra``.

Writes ``evidence/commands/lake-check.txt``; exits 0 only if every check passed.
"""

from __future__ import annotations

import json
import sys
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

from adaptive_recommender.common.config import Settings  # noqa: E402
from adaptive_recommender.common.provenance import collect_provenance  # noqa: E402
from adaptive_recommender.common.spark import build_spark, spark_conf  # noqa: E402

EVIDENCE = ROOT / "evidence" / "commands" / "lake-check.txt"
CASSANDRA_TABLE = "product_stats"


def main() -> int:
    settings = Settings.from_env()
    lines: list[str] = []
    checks: dict[str, bool] = {}

    def emit(line: str) -> None:
        print(line, flush=True)
        lines.append(line)

    emit(f"# lake-check {datetime.now(timezone.utc).isoformat()}")
    emit(f"provenance: {json.dumps(collect_provenance())}")
    packages = spark_conf(settings, ("iceberg", "cassandra"))["spark.jars.packages"]
    emit(f"spark.jars.packages: {packages}")
    cat = settings.lake_catalog
    table = f"{cat}.scratch.probe"

    spark = build_spark("adaptive-recommender-lake-check", settings, packages=("iceberg", "cassandra"))
    try:
        jvm = spark.sparkContext._jvm
        emit(f"spark {spark.version}; iceberg {jvm.org.apache.iceberg.IcebergBuild.fullVersion()}")
        jars = sorted(p.rsplit("/", 1)[-1] for p in (spark.sparkContext.getConf().get("spark.jars", "") or "").split(",") if p)
        if not jars:  # spark.jars is not always populated from spark.jars.packages
            jars = sorted(p.name for p in Path.home().joinpath(".ivy2", "jars").glob("*.jar"))
        emit("resolved jars: " + ", ".join(j for j in jars if "iceberg" in j or "cassandra" in j))
        emit(f"warehouse: {settings.lake_warehouse}")

        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {cat}.scratch")
        spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")
        spark.sql(f"CREATE TABLE {table} (id BIGINT, label STRING, ts TIMESTAMP) USING iceberg "
                  "PARTITIONED BY (days(ts))")
        spark.sql(f"INSERT INTO {table} VALUES (1, 'first', TIMESTAMP '2019-10-01 00:00:00'), "
                  "(2, 'first', TIMESTAMP '2019-10-02 00:00:00')")
        spark.sql(f"INSERT INTO {table} VALUES (3, 'second', TIMESTAMP '2019-11-01 00:00:00')")
        rows = [tuple(r) for r in spark.sql(f"SELECT id, label FROM {table} ORDER BY id").collect()]
        emit(f"select: {rows}")
        checks["select returns 3 rows after 2 inserts"] = len(rows) == 3

        snaps = spark.sql(f"SELECT snapshot_id, operation, committed_at FROM {table}.snapshots "
                          "ORDER BY committed_at").collect()
        for s in snaps:
            emit(f"snapshot {s['snapshot_id']} {s['operation']} {s['committed_at']}")
        checks["2 snapshots (append, append)"] = [s["operation"] for s in snaps] == ["append", "append"]

        first = snaps[0]["snapshot_id"]
        tt = spark.sql(f"SELECT count(*) AS n FROM {table} VERSION AS OF {first}").first()["n"]
        emit(f"time travel VERSION AS OF {first}: {tt} rows")
        checks["time travel to first snapshot sees 2 rows"] = tt == 2

        files = spark.sql(f"SELECT file_path FROM {table}.files").collect()
        emit(f"data files: {len(files)}; first: {files[0]['file_path'] if files else None}")
        checks["data files on the HDFS warehouse"] = bool(files) and all(
            f["file_path"].startswith(settings.lake_warehouse) for f in files)
        spark.sql(f"DROP TABLE {table} PURGE")
        emit(f"dropped {table} (PURGE)")

        cdf = (spark.read.format("org.apache.spark.sql.cassandra")
               .options(keyspace=settings.cassandra_keyspace, table=CASSANDRA_TABLE).load())
        emit(f"cassandra {settings.cassandra_keyspace}.{CASSANDRA_TABLE} schema: {cdf.schema.simpleString()}")
        n = cdf.count()
        emit(f"cassandra {settings.cassandra_keyspace}.{CASSANDRA_TABLE} rows: {n}")
        checks["cassandra connector read"] = n >= 0
    finally:
        spark.stop()

    for name, ok in checks.items():
        emit(f"[{'PASSED' if ok else 'FAILED'}] {name}")
    passed = bool(checks) and all(checks.values())
    emit(f"LAKE CHECK {'OK' if passed else 'FAILED'}")
    EVIDENCE.parent.mkdir(parents=True, exist_ok=True)
    EVIDENCE.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"evidence: {EVIDENCE.relative_to(ROOT)}")
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
