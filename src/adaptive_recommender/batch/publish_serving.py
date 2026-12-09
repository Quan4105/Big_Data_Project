"""P3-T8 publish Gold + ALS candidates to Cassandra (serving layer).

    python -m adaptive_recommender.batch.publish_serving --gold-run-id <gold> --als-run-id <als> [--run-id <id>]

* refuses unless the Gold gate of ``--gold-run-id`` AND the ALS gate of ``--als-run-id`` PASS, and the
  ALS run was built from that Gold run;
* additive schema changes only (``CREATE TABLE IF NOT EXISTS`` for the two new tables,
  ``ADD category_key`` to ``product_stats`` when missing) - nothing is dropped or altered;
* idempotent upserts through the Spark Cassandra connector (same primary key -> same row);
* asserts Cassandra row counts == Gold counts for each published table and writes
  ``evidence/commands/seed-<run_id>.txt``.

Tables: recommendation_candidates <- gold.als_candidates, product_stats <- gold.product_stats,
category_popularity <- gold.category_popularity + the precomputed global Top-200 (partition ``__global__``, P4A-C2;
the count assertion expects the Gold rows plus those 200), user_brand_affinity <- gold.user_brand_affinity.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path
from typing import Any

from adaptive_recommender.batch import lake, quality
from adaptive_recommender.common.lake_rules import GLOBAL_CATEGORY_KEY, GLOBAL_POPULAR_SIZE

EVIDENCE_COMMANDS = Path("evidence/commands")
# Throttled writes (owner decision 2026-11-30 after LOCAL_QUORUM write timeouts at full speed).
CASSANDRA_OUTPUT_CONF = {
    "spark.cassandra.output.concurrent.writes": "1",
    "spark.cassandra.output.batch.grouping.key": "partition",
    "spark.cassandra.output.batch.size.rows": "50",
    "spark.cassandra.output.throughputMBPerSec": "4",
    "spark.cassandra.query.retry.count": "10",
}
WRITE_PARTITIONS = 2
SEED_ORDER = ("product_stats", "category_popularity", "user_brand_affinity", "recommendation_candidates")  # small first
CASSANDRA_FORMAT = "org.apache.spark.sql.cassandra"

NEW_TABLES_CQL = (
    "CREATE TABLE IF NOT EXISTS category_popularity (category_key text, rank int, product_id bigint, "
    "weighted_count double, popularity_score double, updated_at timestamp, PRIMARY KEY ((category_key), rank))",
    "CREATE TABLE IF NOT EXISTS user_brand_affinity (user_id text, brand_rank int, brand text, weighted double, "
    "share double, updated_at timestamp, PRIMARY KEY ((user_id), brand_rank))",
)


PUBLISHED_TABLES = ("recommendation_candidates", "product_stats", "category_popularity", "user_brand_affinity")


def init_tables_cql(init_cql: str, keyspace: str) -> list[str]:
    """The ``CREATE TABLE IF NOT EXISTS ecommerce.<t>`` statements of ``deploy/cassandra/init.cql`` retargeted to ``keyspace``
    (P11-T2: the Airflow demo publishes into a scratch keyspace, never into the serving keyspace ``ecommerce``)."""
    out = []
    for stmt in init_cql.split(";"):
        body = "\n".join(l for l in stmt.splitlines() if not l.strip().startswith("--")).strip()
        if body.startswith("CREATE TABLE IF NOT EXISTS ecommerce."):
            out.append(body.replace("CREATE TABLE IF NOT EXISTS ecommerce.", f"CREATE TABLE IF NOT EXISTS {keyspace}.", 1))
    return out


def ensure_schema(host: str, port: int, keyspace: str,
                  truncate_tables: tuple[str, ...] = (), init_cql: str | None = None) -> tuple[list[str], dict[str, int | None]]:
    """Additive schema changes (+ optional TRUNCATE of exactly ``PUBLISHED_TABLES``).

    Returns (what was done, row counts of the published tables measured immediately before truncating;
    empty when not truncating). ``truncate`` is an explicit opt-in (owner decision, 2026-11-30): fixture or older-run
    rows in the shared serving tables would otherwise break the Cassandra == Gold count assertion.
    """
    from cassandra.cluster import Cluster

    cluster = Cluster([host], port=port, connect_timeout=10.0)
    done: list[str] = []
    before: dict[str, int | None] = {}
    try:
        s = cluster.connect()
        s.execute(f"CREATE KEYSPACE IF NOT EXISTS {keyspace} WITH replication = "
                  f"{{'class': 'SimpleStrategy', 'replication_factor': 1}}")
        s.set_keyspace(keyspace)
        for cql in (init_tables_cql(init_cql, keyspace) if init_cql else []):
            s.execute(cql)
            done.append(cql.split("(")[0].strip())
        for cql in NEW_TABLES_CQL:
            s.execute(cql)
            done.append(cql.split("(")[0].strip())
        cols = {r.column_name for r in s.execute(
            "SELECT column_name FROM system_schema.columns WHERE keyspace_name = %s AND table_name = 'product_stats'",
            (keyspace,))}
        if cols and "category_key" not in cols:
            s.execute("ALTER TABLE product_stats ADD category_key text")
            done.append("ALTER TABLE product_stats ADD category_key text")
        if truncate_tables:
            for t in truncate_tables:
                assert t in PUBLISHED_TABLES, t  # only the four published tables can ever be truncated
                s.execute(f"TRUNCATE {t}", timeout=300)  # row counts before truncating come from the Spark read in main()
                done.append(f"TRUNCATE {t}")
    finally:
        cluster.shutdown()
    return done, before


def global_popular_rows(spark, product_stats):
    """P4A-C2: the global Top-``GLOBAL_POPULAR_SIZE`` list as one extra ``category_popularity`` partition
    (``category_key = __global__``), ordered like the serving fallback (popularity desc, events desc, product_id).

    The 200 rows are collected on the driver and ranked in Python: a global ``row_number()`` window over
    ``orderBy(...).limit(...)`` stalled in Spark 3.5 local mode (stage with no running task, run 20261130T161221Z,
    evidence/logs/seed-cassandra-20261130T161221Z-hung-container.log)."""
    from pyspark.sql import functions as F

    top = (product_stats.select("product_id", "weighted_count", "popularity_score", "event_count", "updated_at")
           .orderBy(F.desc("popularity_score"), F.desc("event_count"), F.asc("product_id"))
           .limit(GLOBAL_POPULAR_SIZE).collect())
    rows = [(GLOBAL_CATEGORY_KEY, rank, int(r["product_id"]), float(r["weighted_count"] or 0.0),
             float(r["popularity_score"] or 0.0), r["updated_at"]) for rank, r in enumerate(top, start=1)]
    return spark.createDataFrame(rows, "category_key string, rank int, product_id bigint, weighted_count double, "
                                       "popularity_score double, updated_at timestamp")


def projections(spark, tables: lake.LakeTables, gold_run_id: str, als_run_id: str) -> dict[str, Any]:
    """cassandra table -> DataFrame in the Cassandra column layout (Gold rows of the given runs)."""
    from pyspark.sql import functions as F

    def gold(name: str, run: str):
        return spark.table(tables.gold(name)).where(F.col("run_id") == run)

    return {
        "recommendation_candidates": gold("als_candidates", als_run_id).select(
            "user_id", F.col("rank").cast("int"), F.col("product_id").cast("long"), "als_score", "model_run_id",
            "updated_at"),
        "product_stats": gold("product_stats", gold_run_id).select(
            F.col("product_id").cast("long"), F.col("category_id").cast("long"), "category_code", "category_key", "brand", F.col("event_count").cast("long"),
            F.col("unique_users").cast("long"), "average_price", "popularity_score", "updated_at"),
        "category_popularity": gold("category_popularity", gold_run_id).select(
            "category_key", F.col("rank").cast("int"), F.col("product_id").cast("long"),
            F.col("weighted_count").cast("double"), "popularity_score", "updated_at").unionByName(
            global_popular_rows(spark, gold("product_stats", gold_run_id))),
        "user_brand_affinity": gold("user_brand_affinity", gold_run_id).select(
            "user_id", F.col("brand_rank").cast("int"), "brand", F.col("weighted").cast("double"), "share", "updated_at"),
    }


def _table_exists(settings, table: str) -> bool:
    from cassandra.cluster import Cluster

    cluster = Cluster([settings.cassandra_host], port=settings.cassandra_port, connect_timeout=10.0)
    try:
        s = cluster.connect()
        rows = s.execute("SELECT table_name FROM system_schema.tables WHERE keyspace_name = %s AND table_name = %s",
                         (settings.cassandra_keyspace, table))
        return rows.one() is not None
    finally:
        cluster.shutdown()


def cassandra_count(spark, keyspace: str, table: str) -> int:
    return (spark.read.format(CASSANDRA_FORMAT).options(keyspace=keyspace, table=table).load().count())


CHUNKS = 20
CHUNK_ATTEMPTS = 5
CHUNK_SLEEP_SECONDS = 30
SPOT_CHECK_USERS = 3


def _log(evidence_path: Path | None, line: str) -> None:
    print(f"[seed] {line}", flush=True)
    if evidence_path is not None:
        with evidence_path.open("a", encoding="utf-8") as f:
            f.write(line + chr(10))


def write_chunked(spark, df, keyspace: str, table: str, evidence_path: Path | None) -> int:
    """Write ``df`` in CHUNKS slices by pmod(xxhash64(user_id), CHUNKS); a failed slice sleeps and is rewritten
    (idempotent upsert), up to CHUNK_ATTEMPTS attempts. Returns the number of Gold rows written."""
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    keyed = df.withColumn("_chunk", F.expr(f"pmod(xxhash64(user_id), {CHUNKS})")).persist(StorageLevel.DISK_ONLY)
    try:
        sizes = {r["_chunk"]: r["n"] for r in keyed.groupBy("_chunk").agg(F.count(F.lit(1)).alias("n")).collect()}
        total = 0
        for k in range(CHUNKS):
            want = int(sizes.get(k, 0))
            for attempt in range(1, CHUNK_ATTEMPTS + 1):
                t0 = time.monotonic()
                try:
                    keyed.where(F.col("_chunk") == k).drop("_chunk").coalesce(WRITE_PARTITIONS).write.format(
                        CASSANDRA_FORMAT).options(keyspace=keyspace, table=table).mode("append").save()
                    _log(evidence_path, f"  chunk {k + 1}/{CHUNKS}: rows={want} attempt={attempt} ok "
                                        f"({round(time.monotonic() - t0, 1)} s)")
                    break
                except Exception as exc:  # noqa: BLE001 - write timeouts surface as Py4J errors
                    first = str(exc).splitlines()[0][:160] if str(exc) else type(exc).__name__
                    _log(evidence_path, f"  chunk {k + 1}/{CHUNKS}: rows={want} attempt={attempt} FAILED after "
                                        f"{round(time.monotonic() - t0, 1)} s: {first}")
                    if attempt == CHUNK_ATTEMPTS:
                        raise
                    time.sleep(CHUNK_SLEEP_SECONDS)
            total += want
        return total
    finally:
        keyed.unpersist()


def spot_check(spark, tables: lake.LakeTables, keyspace: str, als_run_id: str) -> dict[str, Any]:
    """Compare SPOT_CHECK_USERS users' Cassandra rows with gold.als_candidates (rank, product_id, als_score)."""
    from pyspark.sql import functions as F

    gold = spark.table(tables.gold("als_candidates")).where(F.col("run_id") == als_run_id)
    users = [r[0] for r in gold.select("user_id").distinct().orderBy("user_id").limit(SPOT_CHECK_USERS).collect()]
    cass = spark.read.format(CASSANDRA_FORMAT).options(keyspace=keyspace, table="recommendation_candidates").load()
    result = {}
    for u in users:
        g = sorted((r["rank"], r["product_id"], round(r["als_score"], 9))
                   for r in gold.where(F.col("user_id") == u).collect())
        c = sorted((r["rank"], r["product_id"], round(r["als_score"], 9))
                   for r in cass.where(F.col("user_id") == u).collect())
        result[u] = {"gold_rows": len(g), "cassandra_rows": len(c), "equal": g == c}
    return {"users": result, "equal": bool(result) and all(v["equal"] for v in result.values())}


def publish(spark, tables: lake.LakeTables, keyspace: str, gold_run_id: str, als_run_id: str,
            evidence_path: Path | None = None, only: tuple[str, ...] = SEED_ORDER) -> dict[str, Any]:
    out: dict[str, Any] = {}
    frames = projections(spark, tables, gold_run_id, als_run_id)
    for table in [t for t in SEED_ORDER if t in only]:
        df = frames[table]
        t0 = time.monotonic()
        gold_rows = df.count()
        if table == "recommendation_candidates":
            write_chunked(spark, df, keyspace, table, evidence_path)
        else:
            df.coalesce(WRITE_PARTITIONS).write.format(CASSANDRA_FORMAT).options(
                keyspace=keyspace, table=table).mode("append").save()
        write_s = round(time.monotonic() - t0, 1)
        cass_rows = cassandra_count(spark, keyspace, table)
        out[table] = {"gold_rows": gold_rows, "cassandra_rows": cass_rows, "equal": gold_rows == cass_rows,
                      "seconds": write_s}
        line = f"{table}: gold={gold_rows} cassandra={cass_rows} equal={gold_rows == cass_rows} ({write_s} s)"
        print(f"[seed] {line}", flush=True)
        if evidence_path is not None:  # progressive: a later failure still leaves the finished tables on record
            with evidence_path.open("a", encoding="utf-8") as f:
                f.write(line + "\n")
    return out


def main(argv: list[str] | None = None) -> int:
    from adaptive_recommender.common.config import Settings

    settings = Settings.from_env()
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--gold-run-id", required=True)
    p.add_argument("--als-run-id", required=True)
    p.add_argument("--run-id", default=None)
    p.add_argument("--truncate", action="store_true", default=False,
                   help="TRUNCATE the selected published tables (default: all four) before publishing; default off")
    p.add_argument("--create-schema", action="store_true", default=False,
                   help="create the tables of deploy/cassandra/init.cql in CASSANDRA_KEYSPACE first (for a scratch keyspace; refused for `ecommerce`)")
    p.add_argument("--only", choices=PUBLISHED_TABLES, nargs="+", default=None,
                   help="publish (and truncate) only these tables; default all four")
    args = p.parse_args(argv)
    run_id = args.run_id or lake.new_run_id()
    tables = lake.LakeTables(settings.lake_catalog)
    spark = lake.build_lake_spark(f"publish-serving-{run_id}", settings, packages=("iceberg", "cassandra"),
                                 extra_conf=CASSANDRA_OUTPUT_CONF)
    clock = lake.Stopwatch()
    try:
        try:
            gold_gate = quality.require_gate(spark, tables, args.gold_run_id, "gold")
            als_gate = quality.require_gate(spark, tables, args.als_run_id, "als")
        except quality.GateNotPassed as exc:
            print(f"[seed] REFUSED: {exc}", file=sys.stderr)
            return 3
        from pyspark.sql import functions as F

        src = [r[0] for r in spark.table(tables.gold("als_candidates")).where(F.col("run_id") == args.als_run_id)
               .select("gold_run_id").distinct().collect()]
        if src != [args.gold_run_id]:
            print(f"[seed] REFUSED: ALS run {args.als_run_id} was built from Gold run(s) {src}, not {args.gold_run_id}",
                  file=sys.stderr)
            return 3
        clock.lap("gates")
        selected = tuple(args.only) if args.only else PUBLISHED_TABLES
        before_all = {}
        for t in selected:  # recorded for every run, truncating or not
            before_all[t] = cassandra_count(spark, settings.cassandra_keyspace, t) if _table_exists(settings, t) else None
        EVIDENCE_COMMANDS.mkdir(parents=True, exist_ok=True)
        evidence = EVIDENCE_COMMANDS / f"seed-{run_id}.txt"
        evidence.write_text("\n".join([
            f"# P3-T8 seed Cassandra  run_id={run_id}", f"gold_run_id={args.gold_run_id} (gate {gold_gate['check_run_id']})",
            f"als_run_id={args.als_run_id} (gate {als_gate['check_run_id']})",
            "spark.sql.iceberg.vectorization.enabled=false",
            f"cassandra output settings: {json.dumps(CASSANDRA_OUTPUT_CONF)}; coalesce({WRITE_PARTITIONS}) before every write",
            f"order: {[t for t in SEED_ORDER if t in selected]}", f"truncate flag: {args.truncate}; tables: {list(selected)}",
            f"chunked candidates: {CHUNKS} chunks by pmod(xxhash64(user_id), {CHUNKS}), up to {CHUNK_ATTEMPTS} attempts, "
            f"{CHUNK_SLEEP_SECONDS} s sleep between attempts",
            f"rows BEFORE truncating (selected tables, Spark connector count): {json.dumps(before_all)}", ""]) + "\n", encoding="utf-8")
        if args.create_schema and settings.cassandra_keyspace == "ecommerce":
            print("[seed] REFUSED: --create-schema is for scratch keyspaces, not the serving keyspace `ecommerce`", file=sys.stderr)
            return 3
        init_cql = Path("deploy/cassandra/init.cql").read_text(encoding="utf-8") if args.create_schema else None
        schema, before = ensure_schema(settings.cassandra_host, settings.cassandra_port, settings.cassandra_keyspace,
                                       tuple(selected) if args.truncate else (), init_cql)
        with evidence.open("a", encoding="utf-8") as f:
            f.write(f"additive schema changes / truncations: {json.dumps(schema)}\n\n")
        clock.lap("schema")
        counts = publish(spark, tables, settings.cassandra_keyspace, args.gold_run_id, args.als_run_id, evidence,
                         only=selected)
        clock.lap("publish")
        spot = (spot_check(spark, tables, settings.cassandra_keyspace, args.als_run_id)
                if "recommendation_candidates" in selected else None)
        if spot is not None:
            _log(evidence, f"spot check vs gold.als_candidates: {json.dumps(spot)}")
        ok = all(v["equal"] for v in counts.values()) and (spot is None or spot["equal"])
        with evidence.open("a", encoding="utf-8") as f:
            f.write(f"\nRESULT: {'PASS - Cassandra counts == Gold counts' if ok else 'FAIL - counts differ'}\n")
        lake.write_manifest(f"seed-{run_id}", {"job": "publish_serving", "task": "P3-T8", "run_id": run_id,
                                              "gold_run_id": args.gold_run_id, "als_run_id": args.als_run_id,
                                              "schema_changes": schema, "truncate": args.truncate,
                                              "rows_before": before_all, "cassandra_output_conf": CASSANDRA_OUTPUT_CONF,
                                              "write_partitions": WRITE_PARTITIONS, "counts": counts,
                                              "runtime_seconds": clock.marks, "runtime_seconds_total": clock.total,
                                              "iceberg_vectorization_enabled": False, "ok": ok})
        print(f"[seed] {'SEED OK' if ok else 'SEED FAILED (counts differ)'} ; evidence evidence/commands/seed-{run_id}.txt")
        return 0 if ok else 1
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
