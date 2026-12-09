"""B2 join strategies (plan2 §5 P7).

Silver October S10 events joined to a Gold dimension and aggregated: ``broadcast_hint`` (``F.broadcast``), ``smj``
(``autoBroadcastJoinThreshold = -1``: sort-merge join) and ``aqe_auto`` (defaults: AQE on, 10 MB threshold, no hint). Two dimensions:
the small ``gold.product_stats`` (join on product_id, aggregate by brand) and the large ``gold.user_profiles`` (join on user_id,
aggregate by active_days) to show when broadcasting a dimension is a poor idea. The physical join strategy is read from the
executed plan after the run (final plan under AQE). One result file per (dimension, strategy).

    python -m adaptive_recommender.bench.b2_join --run-id <suite id>
"""

from __future__ import annotations

import sys

from adaptive_recommender.bench import common, harness

GOLD_RUN = "20261130T085535Z"
SILVER = "lake.silver.events"
STRATEGIES = {
    "broadcast_hint": {"spark.sql.autoBroadcastJoinThreshold": "10485760", "spark.sql.adaptive.enabled": "true"},
    "smj": {"spark.sql.autoBroadcastJoinThreshold": "-1", "spark.sql.adaptive.enabled": "true"},
    "aqe_auto": {"spark.sql.autoBroadcastJoinThreshold": "10485760", "spark.sql.adaptive.enabled": "true"},
}


def events(spark):
    return (spark.table(SILVER).where("event_time < TIMESTAMP '2019-11-01 00:00:00' AND sample_bucket BETWEEN 0 AND 9")
            .select("product_id", "user_id", "brand", "price"))


XL_PATH = "file:///app/data/generated/bench/user_agg_full_october"


def xlarge_dimension(spark):
    """Per-user aggregates of the FULL October Silver (about 3M rows), written once to scratch Parquet so every repetition reads the same table."""
    import os

    from pyspark.sql import functions as F

    if not (os.path.isdir(XL_PATH.replace("file://", "")) and any(f.endswith(".parquet") for f in os.listdir(XL_PATH.replace("file://", "")))):
        (spark.table(SILVER).where("event_time < TIMESTAMP '2019-11-01 00:00:00' AND user_id IS NOT NULL").groupBy("user_id")
         .agg(F.count(F.lit(1)).alias("total_events"), F.sum("price").alias("total_price"), F.countDistinct("product_id").alias("active_days"))
         .write.mode("overwrite").parquet(XL_PATH))
    return spark.read.parquet(XL_PATH)


def dimension(spark, kind: str):
    from pyspark.sql import functions as F

    if kind == "xlarge_user_agg_full_october":
        return xlarge_dimension(spark)
    name = "product_stats" if kind == "small_product_stats" else "user_profiles"
    cols = ["product_id", "popularity_score"] if kind == "small_product_stats" else ["user_id", "active_days", "total_events"]
    return spark.table(f"lake.gold.{name}").where(F.col("run_id") == GOLD_RUN).select(*cols)


def main() -> int:
    from pyspark.sql import functions as F

    args = common.parse_args(__doc__.split("\n")[0])
    host = harness.read_host_info(args.run_id)
    spark = common.spark_session("bench-b2")
    spark.sparkContext.setLogLevel("WARN")
    ev_rows = events(spark).count()
    for kind, key, group_col in (("small_product_stats", "product_id", "brand"), ("large_user_profiles", "user_id", "active_days"),
                                 ("xlarge_user_agg_full_october", "user_id", "active_days")):
        dim = dimension(spark, kind)
        dim_rows = dim.count()
        if kind.startswith("xlarge"):
            dim_bytes = common.local_dir_bytes(XL_PATH.replace("file://", ""))[0]
        else:
            dim_bytes = int(spark.sql(f"SELECT sum(file_size_in_bytes) AS b FROM lake.gold.{'product_stats' if kind.startswith('small') else 'user_profiles'}.files").first()["b"] or 0)
        for strategy, conf in STRATEGIES.items():
            name = f"{kind}-{strategy}"
            if not common.selected(args, name):
                continue
            for k, v in conf.items():
                spark.conf.set(k, v)
            started = harness.utc_now()
            box: dict = {}

            def fn():
                d = dim if strategy != "broadcast_hint" else F.broadcast(dim)
                agg = (events(spark).join(d, key, "inner")
                       .groupBy(group_col).agg(F.count(F.lit(1)).alias("n"), F.sum("price").alias("revenue"))
                       .orderBy(F.desc("n")))
                rows = agg.collect()
                box["plan"] = common.executed_plan(agg)
                return {"result_rows": len(rows), "joined_events": int(sum(r["n"] for r in rows))}

            warm, meas = harness.measure(spark, f"b2-{name}", fn, warmups=args.warmups, reps=args.reps)
            sig = common.plan_signature(box.get("plan", ""))
            doc = harness.make_result(
                benchmark="B2_join", run_id=f"{args.run_id}-{name}", suite_id=args.run_id, started_at=started, host=host, spark=spark,
                workload={"dataset": "lake.silver.events (Oct, S10) JOIN " + ("per-user aggregates of FULL October Silver (scratch Parquet, extension of the plan: Gold is S10, so its user_profiles is not large)" if kind.startswith("xlarge") else f"lake.gold.{'product_stats' if kind.startswith('small') else 'user_profiles'}"),
                          "sample": "S10", "month": 10, "rows": ev_rows, "dimension": kind, "dimension_rows": dim_rows,
                          "dimension_file_bytes": dim_bytes, "join_key": key, "aggregate_by": group_col, "gold_run_id": GOLD_RUN},
                factor={"name": "join_strategy", "value": strategy}, repetitions=meas, warmups=warm, summary=harness.runtime_summary(meas),
                notes=("Physical strategy taken from the executed plan after the run; the factor is the requested strategy, "
                       f"the strategy actually executed is `physical_plan.join_strategies` = {sig['join_strategies']}."),
                raw_paths=[f"evidence/logs/bench-b2-{args.run_id}.log"],
                extra={"physical_plan": sig, "plan_text_tail": box.get("plan", "")[-1500:]})
            print(f"[b2] {name}: median {doc['summary']['runtime_s_median']} s, strategies {sig['join_strategies']} -> {harness.write_result(doc)}", flush=True)
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
