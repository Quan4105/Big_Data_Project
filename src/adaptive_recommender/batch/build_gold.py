"""P3-T4 Gold tables from October Silver (R2: October only).

Input: ``lake.silver.events`` with ``event_time`` in [2019-10-01, 2019-11-01) and the
sample filter (``S10`` = buckets 0-9, ``FULL`` = none). The job asserts in code that
max(event_time) of the input is < 2019-11-01 and refuses to run unless the Silver quality
gate passed for every Silver run_id it reads (``quality.require_gate``).

Tables (Iceberg, partitioned by ``identity(run_id)``; a re-run with the same run_id
replaces its partition), each with ``run_id``, ``sample_name``, ``updated_at``:

* ``gold.product_stats`` - per product: most frequent category_id/category_code
  (+ category_key) and non-null brand, event_count, unique_users, views/carts/purchases,
  average_price, weighted_count = views + 3 carts + 5 purchases, ``popularity_score`` =
  min-max normalised ``log1p(weighted_count)`` in [0, 1].
* ``gold.category_popularity`` - top-100 products per ``category_key`` by weighted_count
  (``row_number`` window), with rank and the product's popularity_score.
* ``gold.user_profiles`` - per user totals, spending, favourite category/brand, avg and
  median (``percentile_approx``) viewed price, conversion rate, active days, sessions,
  the custom aggregate below, and a **pivot** of event counts over the run's top-10
  category keys (columns ``cat01_events`` ... ``cat10_events``; mapping in
  ``gold.pivot_categories``).
* ``gold.user_category_long`` - the pivot **unpivoted** back to long form.
* ``gold.user_brand_affinity`` - top-5 brands per user, share of the user's weighted
  interactions with a non-null brand.
* ``gold.implicit_feedback`` - (user_id, product_id, rating = sum of
  ``config/ranking.json:als_interaction_weights``), counts, last_event_time.

Custom aggregation (``median_intra_session_gap_s``): per user, the median number of
seconds between consecutive events of the same session. No single built-in aggregate
does this - it needs the events of each group *ordered* and differenced before taking a
median (built-ins would need a ``lag`` window stage plus a second ``percentile``
aggregation). It is one grouped pass with ``applyInPandas``.

    python -m adaptive_recommender.batch.build_gold --sample S10 --run-id <id>
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path
from typing import Any

from adaptive_recommender.batch import lake, quality
from adaptive_recommender.common.lake_rules import OCTOBER_END, sample_filter

OCTOBER_START = "2019-10-01 00:00:00"
POPULARITY_WEIGHTS = {"view": 1.0, "cart": 3.0, "purchase": 5.0}  # Plan 2 P3-T4 formula
TOP_PER_CATEGORY = 100
TOP_BRANDS = 5
PIVOT_CATEGORIES = 10
GOLD_PROPS = {**lake.PARQUET_ZSTD, "write.distribution-mode": "none"}


class OctoberOnlyViolation(AssertionError):
    pass


def load_als_weights(path: str | Path) -> dict[str, float]:
    cfg = json.loads(Path(path).read_text(encoding="utf-8"))
    w = cfg["als_interaction_weights"]
    if not w or any(float(v) <= 0 for v in w.values()):
        raise ValueError(f"als_interaction_weights must be positive, got {w}")
    return {k: float(v) for k, v in w.items()}


def _weight(weights: dict[str, float]):
    from pyspark.sql import functions as F

    expr = None
    for t, v in weights.items():
        expr = F.when(F.col("event_type") == t, F.lit(v)) if expr is None else expr.when(F.col("event_type") == t, F.lit(v))
    return expr.otherwise(F.lit(0.0))


def october_input(spark, tables: lake.LakeTables, sample: str):
    from pyspark.sql import functions as F

    df = spark.table(tables.silver).where(
        (F.col("event_time") >= F.lit(OCTOBER_START).cast("timestamp"))
        & (F.col("event_time") < F.lit(OCTOBER_END).cast("timestamp")))  # R2 filter
    pred = sample_filter(sample)
    if pred:
        df = df.where(pred)
    return df.select("event_time", "event_type", "product_id", "category_id", "category_code", "category_key", "brand",
                     "price", "user_id", "user_session", "event_date", "_silver_run_id")


def assert_october_only(df) -> dict[str, Any]:
    """Second guard (R2): max(event_time) of the actual inputs must be < 2019-11-01."""
    from pyspark.sql import functions as F

    r = df.agg(F.count(F.lit(1)).alias("rows"), F.date_format(F.min("event_time"), "yyyy-MM-dd HH:mm:ss").alias("min"),
               F.date_format(F.max("event_time"), "yyyy-MM-dd HH:mm:ss").alias("max"),
               (F.max("event_time") < F.lit(OCTOBER_END).cast("timestamp")).alias("ok"),
               F.collect_set("_silver_run_id").alias("silver_runs")).collect()[0]
    if r["rows"] == 0:
        raise OctoberOnlyViolation("Gold input is empty")
    if not r["ok"]:
        raise OctoberOnlyViolation(f"Gold input max(event_time)={r['max']} is not < {OCTOBER_END} (R2)")
    return {"rows": int(r["rows"]), "min_event_time": r["min"], "max_event_time": r["max"],
            "max_lt_october_end": True, "silver_run_ids": sorted(r["silver_runs"])}


# ------------------------------------------------------------------ tables
def product_stats(df):
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    pw = POPULARITY_WEIGHTS
    base = df.groupBy("product_id").agg(
        F.count(F.lit(1)).alias("event_count"), F.countDistinct("user_id").alias("unique_users"),
        *[F.sum(F.when(F.col("event_type") == t, 1).otherwise(0)).alias(f"{t}s") for t in ("view", "cart", "purchase")],
        F.avg("price").alias("average_price"))
    base = base.withColumn("weighted_count", F.col("views") * pw["view"] + F.col("carts") * pw["cart"]
                           + F.col("purchases") * pw["purchase"])
    cat = (df.groupBy("product_id", "category_id", "category_code", "category_key").agg(F.count(F.lit(1)).alias("n"))
           .withColumn("r", F.row_number().over(Window.partitionBy("product_id").orderBy(
               F.desc("n"), F.asc_nulls_last("category_id"), F.asc_nulls_last("category_code"))))
           .where("r = 1").drop("n", "r"))
    brand = (df.where(F.col("brand").isNotNull()).groupBy("product_id", "brand").agg(F.count(F.lit(1)).alias("n"))
             .withColumn("r", F.row_number().over(Window.partitionBy("product_id").orderBy(F.desc("n"), "brand")))
             .where("r = 1").select("product_id", "brand"))
    out = base.join(cat, "product_id", "left").join(brand, "product_id", "left")
    lg = F.log1p(F.col("weighted_count"))
    bounds = out.agg(F.min(lg).alias("lo"), F.max(lg).alias("hi")).collect()[0]
    lo, hi = float(bounds["lo"]), float(bounds["hi"])
    score = F.lit(1.0) if hi == lo else (lg - F.lit(lo)) / F.lit(hi - lo)
    # clamp guards against floating-point excursions outside [0, 1]
    out = out.withColumn("popularity_score", F.least(F.lit(1.0), F.greatest(F.lit(0.0), score)))
    return out.select("product_id", "category_id", "category_code", "category_key", "brand", "event_count",
                      "unique_users", "views", "carts", "purchases", "average_price", "weighted_count",
                      "popularity_score"), {"log1p_min": lo, "log1p_max": hi}


def category_popularity(ps):
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    w = Window.partitionBy("category_key").orderBy(F.desc("weighted_count"), F.asc("product_id"))
    return (ps.where(F.col("category_key").isNotNull()).withColumn("rank", F.row_number().over(w))
            .where(F.col("rank") <= TOP_PER_CATEGORY)
            .select("category_key", F.col("rank").cast("int").alias("rank"), "product_id", "weighted_count",
                    "popularity_score"))


def _column_name(i: int) -> str:
    return f"cat{i:02d}_events"


def pivot_categories(df) -> list[dict[str, Any]]:
    from pyspark.sql import functions as F

    top = (df.groupBy("category_key").agg(F.count(F.lit(1)).alias("events"))
           .orderBy(F.desc("events"), F.asc("category_key")).limit(PIVOT_CATEGORIES).collect())
    return [{"position": i + 1, "column_name": _column_name(i + 1), "category_key": r["category_key"],
             "events": int(r["events"])} for i, r in enumerate(top)]


def user_category_pivot(df, mapping: list[dict[str, Any]]):
    """Pivot: one row per user, one event-count column per top-10 category (0 if none)."""
    from pyspark.sql import functions as F

    cols = [m["column_name"] for m in mapping]
    col_of = F.create_map(*[x for m in mapping for x in (F.lit(m["category_key"]), F.lit(m["column_name"]))])
    return (df.where(F.col("category_key").isin(*[m["category_key"] for m in mapping]))
            .withColumn("pivot_col", col_of[F.col("category_key")])
            .groupBy("user_id").pivot("pivot_col", cols).agg(F.count(F.lit(1))).na.fill(0, cols))


def user_category_long(wide, mapping: list[dict[str, Any]]):
    """Unpivot the pivot back to (user_id, category_key, events), dropping zero cells."""
    from pyspark.sql import functions as F

    cols = [m["column_name"] for m in mapping]
    key_of = F.create_map(*[x for m in mapping for x in (F.lit(m["column_name"]), F.lit(m["category_key"]))])
    return (wide.select("user_id", *cols).unpivot("user_id", cols, "category_column", "events")
            .where(F.col("events") > 0)
            .select("user_id", key_of[F.col("category_column")].alias("category_key"), "category_column",
                    F.col("events").cast("bigint").alias("events")))


GAP_SCHEMA = "user_id string, n_sessions long, n_gaps long, median_intra_session_gap_s double"


def _median_gap(pdf):
    """applyInPandas body: one user's events -> median gap (s) between consecutive same-session events."""
    import pandas as pd

    s = pdf.sort_values(["user_session", "ts"], kind="mergesort")
    gaps = s.groupby("user_session", sort=False, dropna=False)["ts"].diff().dropna()
    return pd.DataFrame({"user_id": [pdf["user_id"].iloc[0]],
                         "n_sessions": [int(s["user_session"].nunique(dropna=False))],
                         "n_gaps": [int(len(gaps))],
                         "median_intra_session_gap_s": [float(gaps.median()) if len(gaps) else None]})


def median_session_gaps(df):
    from pyspark.sql import functions as F

    src = df.select("user_id", F.coalesce("user_session", F.lit("")).alias("user_session"),
                    F.col("event_time").cast("long").alias("ts"))
    out = src.groupBy("user_id").applyInPandas(_median_gap, schema=GAP_SCHEMA)
    gap = F.col("median_intra_session_gap_s")
    # pandas turns a missing median into NaN; store it as SQL NULL (user without a gap)
    return out.withColumn("median_intra_session_gap_s", F.when(F.isnan(gap), F.lit(None).cast("double")).otherwise(gap))


def user_profiles(df, wide, gaps):
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    pw = POPULARITY_WEIGHTS
    w = _weight(pw)
    is_view = F.col("event_type") == "view"
    base = df.groupBy("user_id").agg(
        F.count(F.lit(1)).alias("total_events"),
        *[F.sum(F.when(F.col("event_type") == t, 1).otherwise(0)).alias(f"total_{t}s") for t in ("view", "cart", "purchase")],
        F.sum(F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(0.0)).alias("total_spending"),
        F.avg(F.when(is_view, F.col("price"))).alias("avg_viewed_price"),
        F.percentile_approx(F.when(is_view, F.col("price")), 0.5, 10000).alias("median_viewed_price"),
        F.countDistinct("event_date").alias("active_days"),
        F.countDistinct(F.coalesce("user_session", F.lit(""))).alias("sessions"),
        F.min("event_time").alias("first_event_time"), F.max("event_time").alias("last_event_time"))
    base = base.withColumn("conversion_rate", F.when(F.col("total_views") > 0,
                                                     F.col("total_purchases") / F.col("total_views")))

    def favourite(col: str, name: str):
        g = (df.where(F.col(col).isNotNull()).withColumn("w", w).groupBy("user_id", col).agg(F.sum("w").alias("sw"))
             .withColumn("r", F.row_number().over(Window.partitionBy("user_id").orderBy(F.desc("sw"), F.asc(col)))))
        return g.where("r = 1").select("user_id", F.col(col).alias(name))

    out = (base.join(favourite("category_key", "favorite_category_key"), "user_id", "left")
           .join(favourite("brand", "favorite_brand"), "user_id", "left")
           .join(gaps.select("user_id", "median_intra_session_gap_s"), "user_id", "left")
           .join(wide, "user_id", "left"))
    cols = [c for c in wide.columns if c != "user_id"]
    return out.na.fill(0, cols)


def user_brand_affinity(df):
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    b = (df.where(F.col("brand").isNotNull()).withColumn("w", _weight(POPULARITY_WEIGHTS))
         .groupBy("user_id", "brand").agg(F.sum("w").alias("weighted")).where(F.col("weighted") > 0))
    tot = Window.partitionBy("user_id")
    rk = Window.partitionBy("user_id").orderBy(F.desc("weighted"), F.asc("brand"))
    return (b.withColumn("share", F.col("weighted") / F.sum("weighted").over(tot))
            .withColumn("brand_rank", F.row_number().over(rk)).where(F.col("brand_rank") <= TOP_BRANDS)
            .select("user_id", "brand", F.col("brand_rank").cast("int").alias("brand_rank"), "weighted", "share"))


def implicit_feedback(df, weights: dict[str, float]):
    from pyspark.sql import functions as F

    return (df.where(F.col("event_type").isin(*weights)).withColumn("w", _weight(weights))
            .groupBy("user_id", "product_id").agg(
                F.sum("w").alias("rating"), F.count(F.lit(1)).alias("interactions"),
                *[F.sum(F.when(F.col("event_type") == t, 1).otherwise(0)).alias(f"{t}s") for t in ("view", "cart", "purchase")],
                F.max("event_time").alias("last_event_time")))


def write_gold(spark, tables: lake.LakeTables, name: str, df, run_id: str, sample: str, updated_at) -> int:
    from pyspark.sql import functions as F

    lake.ensure_namespaces(spark, tables, ["gold"])
    full = tables.gold(name)
    out = df.select("*", F.lit(run_id).alias("run_id"), F.lit(sample).alias("sample_name"),
                    F.lit(updated_at).cast("timestamp").alias("updated_at"))
    if lake.table_exists(spark, full):
        out.writeTo(full).overwritePartitions()
    else:
        w = out.writeTo(full).using("iceberg").partitionedBy(F.col("run_id"))
        for k, v in GOLD_PROPS.items():
            w = w.tableProperty(k, v)
        w.create()
    return spark.table(full).where(F.col("run_id") == run_id).count()


def build(spark, tables: lake.LakeTables, sample: str, run_id: str, weights: dict[str, float],
          require_silver_gate: bool = True, clock: lake.Stopwatch | None = None) -> dict[str, Any]:
    from pyspark import StorageLevel

    clock = clock or lake.Stopwatch()
    inp = october_input(spark, tables, sample).persist(StorageLevel.MEMORY_AND_DISK)
    try:
        guard = assert_october_only(inp)
        clock.lap("input + October guard")
        gates = {}
        if require_silver_gate:
            for sid in guard["silver_run_ids"]:
                gates[sid] = quality.require_gate(spark, tables, sid, "silver")
        updated_at = lake.utc_now()
        counts: dict[str, int] = {}
        ps, pop_bounds = product_stats(inp)
        ps = ps.persist(StorageLevel.MEMORY_AND_DISK)
        counts["product_stats"] = write_gold(spark, tables, "product_stats", ps, run_id, sample, updated_at)
        clock.lap("product_stats")
        counts["category_popularity"] = write_gold(spark, tables, "category_popularity", category_popularity(ps),
                                                   run_id, sample, updated_at)
        ps.unpersist()
        clock.lap("category_popularity")
        mapping = pivot_categories(inp)
        mdf = spark.createDataFrame([(m["position"], m["column_name"], m["category_key"], m["events"]) for m in mapping],
                                    "position int, column_name string, category_key string, events long")
        counts["pivot_categories"] = write_gold(spark, tables, "pivot_categories", mdf, run_id, sample, updated_at)
        wide = user_category_pivot(inp, mapping)
        gaps = median_session_gaps(inp)
        counts["user_profiles"] = write_gold(spark, tables, "user_profiles", user_profiles(inp, wide, gaps), run_id,
                                             sample, updated_at)
        clock.lap("user_profiles (pivot + custom aggregation)")
        from pyspark.sql import functions as F

        prof = spark.table(tables.gold("user_profiles")).where(F.col("run_id") == run_id)
        long_df = user_category_long(prof, mapping)
        counts["user_category_long"] = write_gold(spark, tables, "user_category_long", long_df, run_id, sample, updated_at)
        cols = [m["column_name"] for m in mapping]
        wide_sum = prof.agg(sum(F.sum(c) for c in cols).alias("s")).collect()[0]["s"]
        long_sum = (spark.table(tables.gold("user_category_long")).where(F.col("run_id") == run_id)
                    .agg(F.sum("events")).collect()[0][0])
        clock.lap("user_category_long (unpivot)")
        counts["user_brand_affinity"] = write_gold(spark, tables, "user_brand_affinity", user_brand_affinity(inp),
                                                   run_id, sample, updated_at)
        clock.lap("user_brand_affinity")
        counts["implicit_feedback"] = write_gold(spark, tables, "implicit_feedback", implicit_feedback(inp, weights),
                                                 run_id, sample, updated_at)
        clock.lap("implicit_feedback")
        gap_stats = prof.agg(F.count("median_intra_session_gap_s").alias("users_with_gap"),
                             F.percentile_approx("median_intra_session_gap_s", 0.5, 10000).alias("median_of_medians")
                             ).collect()[0].asDict()
    finally:
        inp.unpersist()
    return {"sample": sample, "input": guard, "silver_gates": gates, "updated_at": updated_at.isoformat(),
            "row_counts": counts, "popularity_log1p_bounds": pop_bounds, "pivot_mapping": mapping,
            "pivot_unpivot_consistency": {"wide_cell_sum": int(wide_sum or 0), "long_events_sum": int(long_sum or 0),
                                          "equal": int(wide_sum or 0) == int(long_sum or 0)},
            "custom_aggregation": {"name": "median_intra_session_gap_s", "method": "groupBy(user_id).applyInPandas",
                                   **{k: (float(v) if isinstance(v, float) else v) for k, v in gap_stats.items()}},
            "weights": {"popularity": POPULARITY_WEIGHTS, "als_interaction_weights": weights}}


def main(argv: list[str] | None = None) -> int:
    from adaptive_recommender.common.config import Settings

    settings = Settings.from_env()
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--sample", choices=("S1", "S10", "FULL"), default=settings.sample_name)
    p.add_argument("--run-id", default=None)
    p.add_argument("--ranking-config", default=settings.ranking_config_path)
    args = p.parse_args(argv)

    run_id = args.run_id or lake.new_run_id()
    weights = load_als_weights(args.ranking_config)
    tables = lake.LakeTables(settings.lake_catalog)
    spark = lake.build_lake_spark(f"gold-{args.sample}-{run_id}", settings)
    clock = lake.Stopwatch()
    try:
        try:
            info = build(spark, tables, args.sample, run_id, weights, clock=clock)
        except quality.GateNotPassed as exc:
            print(f"[gold] REFUSED: {exc}", file=sys.stderr)
            return 3
        except OctoberOnlyViolation as exc:
            print(f"[gold] REFUSED (R2): {exc}", file=sys.stderr)
            return 4
        gate = quality.run_gold_checks(spark, tables, run_id)  # all 18 checks computed from the Gold tables (P3A-C1)
        clock.lap("quality gate")
        manifest = {"job": "gold", "task": "P3-T4", "run_id": run_id, "ranking_config": args.ranking_config,
                    "tables": {t: tables.gold(t) for t in info["row_counts"]}, **info, "quality_gate": gate,
                    "spark_conf": {k: v for k, v in spark.sparkContext.getConf().getAll()
                                   if k in ("spark.master", "spark.driver.memory", "spark.sql.shuffle.partitions")},
                    "runtime_seconds": clock.marks, "runtime_seconds_total": clock.total, "ok": gate["passed"]}
        path = lake.write_manifest(f"gold-{args.sample}-{run_id}", manifest)
        print(f"[gold] row counts {info['row_counts']}")
        print(f"[gold] manifest: {path} ; {'GOLD OK' if gate['passed'] else 'GOLD FAILED (quality gate)'}")
        return 0 if gate["passed"] else 1
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
