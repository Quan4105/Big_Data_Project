"""B3 cache / persist (plan2 §5 P7).

One filtered Silver DataFrame (October S10, view/cart/purchase with a brand) reused by three aggregations. Factor = storage:
``none`` (recomputed from Iceberg every time), ``cache`` (``df.cache()``, which in Spark 3.5 is MEMORY_AND_DISK),
``memory_and_disk`` (explicit ``persist``), ``disk_only``. One repetition = persist (if any) + the three actions + unpersist;
first-action time, later-action times and the storage memory / disk used (REST ``/storage/rdd``) are recorded.

    python -m adaptive_recommender.bench.b3_cache --run-id <suite id>
"""

from __future__ import annotations

import sys
import time

from adaptive_recommender.bench import common, harness, spark_metrics

SILVER = "lake.silver.events"
LEVELS = ("none", "cache", "memory_and_disk", "disk_only")


def filtered(spark):
    return (spark.table(SILVER).where("event_time < TIMESTAMP '2019-11-01 00:00:00' AND sample_bucket BETWEEN 0 AND 9 "
                                      "AND event_type IN ('view','cart','purchase') AND brand IS NOT NULL")
            .select("event_type", "category_key", "brand", "price", "user_id"))


def main() -> int:
    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    args = common.parse_args(__doc__.split("\n")[0])
    host = harness.read_host_info(args.run_id)
    spark = common.spark_session("bench-b3")
    spark.sparkContext.setLogLevel("WARN")
    rows = filtered(spark).count()
    rest = spark_metrics.RestClient(spark.sparkContext)
    for level in LEVELS:
        if not common.selected(args, level):
            continue
        started = harness.utc_now()

        def fn():
            spark.catalog.clearCache()
            df = filtered(spark)
            if level == "cache":
                df = df.cache()
            elif level == "memory_and_disk":
                df = df.persist(StorageLevel.MEMORY_AND_DISK)
            elif level == "disk_only":
                df = df.persist(StorageLevel.DISK_ONLY)
            t0 = time.perf_counter()
            df.groupBy("event_type").agg(F.count(F.lit(1)).alias("n"), F.avg("price").alias("p")).collect()
            first = time.perf_counter() - t0
            mem = disk = parts = 0
            if level != "none":
                for r in rest.storage_rdds():
                    mem += int(r.get("memoryUsed", 0))
                    disk += int(r.get("diskUsed", 0))
                    parts += int(r.get("numCachedPartitions", 0))
            t1 = time.perf_counter()
            df.groupBy("category_key").agg(F.sum("price").alias("revenue")).collect()
            second = time.perf_counter() - t1
            t2 = time.perf_counter()
            df.groupBy("brand").agg(F.countDistinct("user_id").alias("users")).collect()
            third = time.perf_counter() - t2
            df.unpersist(blocking=True)
            return {"first_action_s": round(first, 3), "second_action_s": round(second, 3), "third_action_s": round(third, 3),
                    "later_actions_s": round(second + third, 3), "storage_memory_bytes": mem, "storage_disk_bytes": disk,
                    "cached_partitions": parts}

        warm, meas = harness.measure(spark, f"b3-{level}", fn, warmups=args.warmups, reps=args.reps)
        summary = harness.runtime_summary(meas)
        for k in ("first_action_s", "later_actions_s"):
            s = harness.spread([float(r[k]) for r in meas if k in r])
            summary[f"{k}_median"] = s.get("median")
            summary[f"{k}_max"] = s.get("max")
        doc = harness.make_result(
            benchmark="B3_cache", run_id=f"{args.run_id}-{level}", suite_id=args.run_id, started_at=started, host=host, spark=spark,
            workload={"dataset": "lake.silver.events filtered (view/cart/purchase, brand not null)", "sample": "S10", "month": 10,
                      "rows": rows, "actions": ["groupBy event_type avg price", "groupBy category_key sum price", "groupBy brand countDistinct user_id"]},
            factor={"name": "storage_level", "value": level}, repetitions=meas, warmups=warm, summary=summary,
            notes="runtime_s = persist + 3 actions + unpersist; first_action_s includes materialising the cache. df.cache() == MEMORY_AND_DISK in Spark 3.5.",
            raw_paths=[f"evidence/logs/bench-b3-{args.run_id}.log"])
        print(f"[b3] {level}: median {summary['runtime_s_median']} s first {summary.get('first_action_s_median')} later {summary.get('later_actions_s_median')} -> {harness.write_result(doc)}", flush=True)
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
