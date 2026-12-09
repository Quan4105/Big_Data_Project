"""B1 storage format and pruning (plan2 §5 P7, D-18).

Q1 "daily purchases and revenue by category_key for 2019-10-15..21 where brand is not null" over
(a) the raw October CSV in HDFS, (b) a plain non-partitioned Parquet copy of Silver October, (c) the Iceberg Silver table
partitioned by days(event_time). Q2 ``sample_bucket = 0`` on (b) vs (c) shows file-level statistics pruning
(Silver is written ``ORDERED BY sample_bucket, user_id, event_time``; the flat copy is repartitioned by hash, so its row groups
carry no useful bucket statistics). One result file per variant; each is >= 1 warm-up + 5 measured repetitions.

    python -m adaptive_recommender.bench.b1_storage --run-id <suite id> [--rebuild-flat]
"""

from __future__ import annotations

import sys
import time

from adaptive_recommender.bench import common, harness
from adaptive_recommender.common.lake_rules import CATEGORY_KEY_EXPR, TS_FORMAT

FLAT_PATH = "/app/data/generated/bench/silver_flat"
FLAT_URI = "file://" + FLAT_PATH
RAW_CSV = "hdfs://namenode:8020/raw/rees46/2019-Oct.csv"
SILVER = "lake.silver.events"
CAP_S = 90 * 60  # D-18 per-variant cap
MIN_FREE_GIB = 15.0
RANGE = "event_time >= TIMESTAMP '2019-10-15 00:00:00' AND event_time < TIMESTAMP '2019-10-22 00:00:00'"


def q1(src: str, extra: str = "") -> str:
    return (f"SELECT to_date(event_time) AS d, category_key, count(*) AS purchases, sum(price) AS revenue FROM {src} "
            f"WHERE event_type = 'purchase' AND brand IS NOT NULL AND {RANGE}{extra} GROUP BY 1, 2")


def q2(src: str, extra: str = "") -> str:
    return (f"SELECT count(*) AS n, sum(price) AS revenue FROM {src} WHERE sample_bucket = 0 "
            f"AND event_time < TIMESTAMP '2019-11-01 00:00:00'{extra}")


def csv_view(spark) -> None:
    """Typed view over the raw CSV: the parse + category_key derivation is part of what the raw format costs per query."""
    from adaptive_recommender.batch.rees46_reader import read_raw_csv

    raw = read_raw_csv(spark, RAW_CSV)
    raw.createOrReplaceTempView("raw_events")
    spark.sql(f"CREATE OR REPLACE TEMP VIEW csv_events AS SELECT to_timestamp(event_time, '{TS_FORMAT}') AS event_time, event_type, "
              f"{CATEGORY_KEY_EXPR} AS category_key, brand, CAST(price AS double) AS price, user_id, "
              f"CASE WHEN user_id IS NULL THEN -1 ELSE pmod(xxhash64(user_id), 100) END AS sample_bucket FROM raw_events")


def build_flat(spark, rebuild: bool) -> dict:
    import os

    if os.path.isdir(FLAT_PATH) and not rebuild and any(f.endswith(".parquet") for f in os.listdir(FLAT_PATH)):
        n, files = common.local_dir_bytes(FLAT_PATH)
        return {"built_now": False, "bytes": n, "files": files}
    free = common.free_gib()
    if free < MIN_FREE_GIB:
        raise SystemExit(f"STOP: only {free} GiB free before writing the flat Parquet copy (< {MIN_FREE_GIB})")
    t0 = time.perf_counter()
    spark.conf.set("spark.sql.parquet.compression.codec", "zstd")
    (spark.table(SILVER).where("event_time < TIMESTAMP '2019-11-01 00:00:00'").repartition(32)
     .write.mode("overwrite").parquet(FLAT_URI))
    n, files = common.local_dir_bytes(FLAT_PATH)
    return {"built_now": True, "bytes": n, "files": files, "write_seconds": round(time.perf_counter() - t0, 1),
            "free_gib_before": free, "free_gib_after": common.free_gib()}


def run_variant(spark, args, host, *, name: str, query: str, factor: dict, workload: dict, notes: str) -> None:
    started = harness.utc_now()
    group = f"b1-{name}"

    def fn():
        rows = spark.sql(query).collect()
        return {"result_rows": len(rows), "purchases_total": int(sum((r["purchases"] or 0) for r in rows)) if rows and "purchases" in rows[0].asDict() else None,
                "count_n": int(rows[0]["n"]) if rows and "n" in rows[0].asDict() else None}

    warm, meas = harness.measure(spark, group, fn, warmups=args.warmups, reps=args.reps, deadline_s=CAP_S)
    capped = len(meas) < args.reps
    sample = workload["sample"]
    if capped:  # D-18: fall back to S10 for this variant (stated in the file)
        print(f"[b1] {name}: 90-min cap hit with {len(meas)}/{args.reps} repetitions -> S10 fallback", flush=True)
        extra = " AND sample_bucket BETWEEN 0 AND 9"
        qs = query.replace(" GROUP BY", extra + " GROUP BY") if " GROUP BY" in query else query + extra
        warm, meas = harness.measure(spark, group + "-s10", lambda: spark.sql(qs).collect() and None, warmups=args.warmups, reps=args.reps)
        sample = "S10"
        notes += " 90-minute cap exceeded on FULL October; this variant was re-run on S10 (sample_bucket 0-9)."
    doc = harness.make_result(benchmark="B1_storage", run_id=f"{args.run_id}-{name}", suite_id=args.run_id, started_at=started, host=host,
                              spark=spark, workload={**workload, "sample": sample}, factor=factor, repetitions=meas, warmups=warm,
                              summary=harness.runtime_summary(meas), notes=notes, raw_paths=[f"evidence/logs/bench-b1-{args.run_id}.log"])
    path = harness.write_result(doc)
    print(f"[b1] {name}: median {doc['summary']['runtime_s_median']} s ({len(meas)} reps) -> {path}", flush=True)


def main() -> int:
    args = common.parse_args(__doc__.split("\n")[0], [("--rebuild-flat", {"action": "store_true"})])
    host = harness.read_host_info(args.run_id)
    spark = common.spark_session("bench-b1")
    spark.sparkContext.setLogLevel("WARN")
    flat = build_flat(spark, args.rebuild_flat)
    print(f"[b1] flat parquet: {flat}", flush=True)
    silver_oct = spark.table(SILVER).where("event_time < TIMESTAMP '2019-11-01 00:00:00'")
    rows = silver_oct.count()
    files = spark.sql(f"SELECT count(*) AS n, sum(file_size_in_bytes) AS b FROM {SILVER}.files WHERE partition.event_time_day < DATE '2019-11-01'").first()
    csv_bytes = common.hdfs_bytes(spark, RAW_CSV)
    base = {"month": 10, "rows_silver_october": rows, "sample": "FULL", "note_rows": "CSV holds the raw rows (duplicates/invalid included); Silver and the Parquet copy hold the cleaned rows"}
    variants = [
        ("csv_q1", "a_csv_hdfs", q1("csv_events"), {"dataset": "2019-Oct.csv (HDFS)", "bytes": csv_bytes, "query": "Q1", "files": 1},
         "Raw CSV on HDFS, all-string schema + typed view (timestamp parse, category_key derivation, price cast per query). No pruning possible."),
        ("flat_q1", "b_parquet_flat", q1(f"parquet.`{FLAT_URI}`"), {"dataset": "silver_flat (plain Parquet, zstd, not partitioned)", "bytes": flat["bytes"], "files": flat["files"], "query": "Q1"},
         "Plain non-partitioned Parquet copy of Silver October; only Parquet row-group statistics can prune."),
        ("iceberg_q1", "c_iceberg_days", q1(SILVER), {"dataset": "lake.silver.events (Iceberg, days(event_time))", "bytes": int(files["b"] or 0), "files": int(files["n"] or 0), "query": "Q1"},
         "Iceberg Silver partitioned by days(event_time): the 7-day range reads 7 partitions; byte/file counts above are October only."),
        ("flat_q2", "b_parquet_flat", q2(f"parquet.`{FLAT_URI}`"), {"dataset": "silver_flat", "bytes": flat["bytes"], "files": flat["files"], "query": "Q2"},
         "Point filter sample_bucket = 0 on the flat copy: bucket values are spread over every file (hash repartition), little can be skipped."),
        ("iceberg_q2", "c_iceberg_days", q2(SILVER), {"dataset": "lake.silver.events", "bytes": int(files["b"] or 0), "files": int(files["n"] or 0), "query": "Q2"},
         "Point filter sample_bucket = 0 on Iceberg: Silver is ordered by sample_bucket within each day, so file min/max statistics skip files."),
    ]
    csv_view(spark)
    for name, fmt, query, workload, notes in variants:
        if not common.selected(args, name):
            continue
        run_variant(spark, args, host, name=name, query=query, factor={"name": "format", "value": fmt},
                    workload={"dataset": workload.pop("dataset"), **base, **workload}, notes=notes)
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
