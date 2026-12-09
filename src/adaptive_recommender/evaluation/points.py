"""P6-T1 prediction points (plan2 section 6, frozen).

From ``lake.silver.events`` NOVEMBER, sample S10, October-warm users (they have ALS candidates in the given ALS run), sessions
with >= 2 events: the points are the event positions ``2 .. min(n, 11)`` of each session (target = the event at that position,
prefix = the earlier events of the SAME session). At most ``TARGET_SESSIONS`` sessions are kept by a recorded deterministic rule:

    keep session  <=>  pmod(xxhash64(user_session), MODULUS) < T      with  T = floor(MODULUS * TARGET_SESSIONS / eligible)

and, if that still exceeds the cap, the sessions with the smallest ``(hash, user_session)``. Split by the session's first November
event: validation = starts before 2019-11-08, test = from 2019-11-08. Only ``dup_ordinal = 1`` rows are used (D-07: exact
duplicates are not events twice); sessions that began in October are truncated at November 1 (their first November event is the
start). Only Silver November is read here; the models/popularity tables the scorers use are October runs (checked in ``run_eval``).

Prefix = the earlier events of the session that are STRICTLY EARLIER IN TIME than the target: REES46 timestamps have one-second
resolution, so events of a session can share the target's second, and their order is arbitrary; such events are not in the prefix
(the counts of trimmed and empty prefixes are logged). Leakage guard (asserted and logged): every prefix event time is strictly
earlier than the point's ``t_ref`` and a prefix never holds more than ``position - 1`` events.
"""

from __future__ import annotations

from typing import Any

from adaptive_recommender.batch import build_gold, lake
from adaptive_recommender.common.lake_rules import sample_filter
from adaptive_recommender.evaluation import scorers

NOV_START, DEC_START = "2019-11-01 00:00:00", "2019-12-01 00:00:00"
VALIDATION_END = "2019-11-08 00:00:00"  # validation: sessions starting Nov 1-7; test: Nov 8-30
TARGET_SESSIONS = 30_000
MODULUS = 1000
MAX_POSITION = 11
SAMPLE = "S10"
PREFIX_FIELDS = "event_time timestamp, event_type string, product_id bigint, category_key string"


def sampling_threshold(eligible: int, target: int = TARGET_SESSIONS, modulus: int = MODULUS) -> int:
    """T of the recorded rule: how many of the ``modulus`` hash buckets are kept (all when the cap is not exceeded)."""
    if eligible <= target:
        return modulus
    return max(1, (modulus * target) // eligible)


def build_eval_points(spark: Any, tables: lake.LakeTables, gold_run_id: str, als_run_id: str, session_weights: dict[str, float],
                      target_sessions: int = TARGET_SESSIONS, modulus: int = MODULUS) -> tuple[Any, dict[str, Any]]:
    """Return ``(points DataFrame, info)``; ``info`` holds every count the report needs (and the leakage assertion)."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    nov = (spark.table(tables.silver)
           .where((F.col("event_time") >= F.lit(NOV_START).cast("timestamp")) & (F.col("event_time") < F.lit(DEC_START).cast("timestamp")))
           .where(sample_filter(SAMPLE))
           .where("dup_ordinal = 1 AND user_session IS NOT NULL AND length(user_session) > 0 AND user_id IS NOT NULL")
           .select("user_id", "user_session", "event_id", "event_time", "event_type", "product_id", "category_key"))
    warm = spark.table(tables.gold("als_candidates")).where(F.col("run_id") == als_run_id).select("user_id").distinct()

    all_sessions = nov.groupBy("user_id", "user_session").agg(F.count(F.lit(1)).alias("n"), F.min("event_time").alias("start")).where("n >= 2")
    cold_agg = (all_sessions.join(F.broadcast(warm), "user_id", "left_anti")
                .agg(F.count(F.lit(1)).alias("sessions"), F.sum(F.least(F.col("n"), F.lit(MAX_POSITION)) - 1).alias("points")).collect()[0])
    sessions = all_sessions.join(F.broadcast(warm), "user_id", "left_semi")
    h = F.pmod(F.xxhash64("user_session"), F.lit(modulus))
    sessions = sessions.withColumn("h", h).cache()
    eligible = sessions.count()
    threshold = sampling_threshold(eligible, target_sessions, modulus)
    picked = sessions.where(F.col("h") < threshold)
    n_under_rule = picked.count()
    if n_under_rule > target_sessions:  # still above the cap: the smallest (hash, session) win
        picked = picked.orderBy("h", "user_session").limit(target_sessions)
    picked = picked.select("user_id", "user_session", "start", "n").cache()
    sampled = picked.count()

    ev = nov.join(picked.select("user_id", "user_session", "start"), ["user_id", "user_session"], "inner")
    order = Window.partitionBy("user_id", "user_session").orderBy("event_time", "event_id")
    ev = ev.withColumn("position", F.row_number().over(order))
    prefix_window = order.rowsBetween(Window.unboundedPreceding, -1)
    ev = ev.withColumn("prefix_events", F.collect_list(F.struct("event_time", "event_type", "product_id", "category_key")).over(prefix_window))
    profiles = (spark.table(tables.gold("user_profiles")).where(F.col("run_id") == gold_run_id)
                .select("user_id", "favorite_category_key"))
    points = (ev.where((F.col("position") >= 2) & (F.col("position") <= MAX_POSITION))
              .join(profiles, "user_id", "left")
              .select(F.concat_ws("#", F.col("user_session"), F.col("position").cast("string")).alias("point_id"), "user_id",
                      "user_session", F.col("event_time").alias("t_ref"), F.col("product_id").alias("target_product_id"),
                      F.col("category_key").alias("target_category_key"), F.col("event_type").alias("target_event_type"),
                      F.when(F.col("start") < F.lit(VALIDATION_END).cast("timestamp"), "validation").otherwise("test").alias("split"),
                      "position", F.col("start").alias("session_start"), "prefix_events", "favorite_category_key"))

    weights = dict(session_weights)

    @F.udf("string")
    def dominant(prefix):  # the prefix's dominant category (largest summed session weight), reused from the scorers
        return scorers.dominant_category([{"category_key": e["category_key"], "event_type": e["event_type"]} for e in (prefix or [])], weights)

    # strictly earlier in time: same-second events of the session (arbitrary order) are not part of the prefix
    points = points.withColumn("prefix_events", F.expr("filter(prefix_events, e -> e.event_time < t_ref)"))
    points = points.withColumn("dominant_category_key", dominant("prefix_events"))
    points = (points.withColumn("category_shift", F.when(F.col("favorite_category_key").isNotNull() & F.col("dominant_category_key").isNotNull(),
                                                         F.col("dominant_category_key") != F.col("favorite_category_key")))
              .withColumn("same_category", F.when(F.col("category_shift").isNotNull(), ~F.col("category_shift")))
              .cache())

    # ---- leakage guard: prefix strictly before t_ref, prefix length == position - 1 (asserted over every point)
    total = points.count()
    late = points.where(F.expr("exists(prefix_events, e -> e.event_time >= t_ref)")).count()
    too_long = points.where(F.size("prefix_events") > (F.col("position") - 1)).count()
    trimmed = points.where(F.size("prefix_events") < (F.col("position") - 1)).count()
    empty_prefix = points.where(F.size("prefix_events") == 0).count()
    assert late == 0, f"leakage: {late} prefix events are not earlier than t_ref"
    assert too_long == 0, f"{too_long} points have a prefix longer than position - 1"
    per_split = {r["split"]: (r["points"], r["sessions"]) for r in
                 points.groupBy("split").agg(F.count(F.lit(1)).alias("points"), F.countDistinct("user_id", "user_session").alias("sessions")).collect()}
    seg = points.agg(F.sum(F.when(F.col("category_shift"), 1).otherwise(0)).alias("shift"),
                     F.sum(F.when(F.col("same_category"), 1).otherwise(0)).alias("same"),
                     F.sum(F.when(F.col("target_event_type") == "purchase", 1).otherwise(0)).alias("purchase")).collect()[0]
    info = {
        "november_window": [NOV_START, DEC_START], "sample": SAMPLE, "min_events_per_session": 2, "max_position": MAX_POSITION,
        "warm_users_source": f"gold.als_candidates run {als_run_id}", "gold_run_id": gold_run_id, "als_run_id": als_run_id,
        "dedup": "dup_ordinal = 1 (D-07)", "validation_sessions_start_before": VALIDATION_END,
        "sampling_rule": f"pmod(xxhash64(user_session), {modulus}) < T, then smallest (hash, user_session) up to {target_sessions}",
        "modulus": modulus, "threshold_T": threshold, "target_sessions": target_sessions,
        "eligible_warm_sessions": eligible, "sessions_after_hash_rule": n_under_rule, "sampled_sessions": sampled,
        "points_total": total, "points_validation": per_split.get("validation", (0, 0))[0], "points_test": per_split.get("test", (0, 0))[0],
        "sessions_validation": per_split.get("validation", (0, 0))[1], "sessions_test": per_split.get("test", (0, 0))[1],
        "segment_points": {"category_shift": int(seg["shift"] or 0), "same_category": int(seg["same"] or 0),
                           "purchase_points": int(seg["purchase"] or 0)},
        "cold_users": {"sessions_cold": int(cold_agg["sessions"] or 0), "points_cold": int(cold_agg["points"] or 0),
                       "sessions_warm_eligible": eligible},
        "leakage_assertion": {"checked_points": total, "prefix_events_not_before_t_ref": late, "prefix_longer_than_position_minus_1": too_long,
                              "passed": True},
        "prefix_rule": "events of the same session strictly earlier in time than the target (same-second events are excluded)",
        "points_with_trimmed_prefix_same_second_ties": trimmed, "points_with_empty_prefix": empty_prefix,
        "iceberg_vectorization_enabled": False,
    }
    return points, info


def write_eval_points(spark: Any, tables: lake.LakeTables, points: Any, run_id: str, updated_at: Any) -> int:
    """``lake.gold.eval_points`` (new table, partitioned by run_id; the P3 Gold outputs are untouched)."""
    return build_gold.write_gold(spark, tables, "eval_points", points, run_id, SAMPLE, updated_at)
