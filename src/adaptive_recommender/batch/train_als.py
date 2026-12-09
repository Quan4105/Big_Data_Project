"""P3-T7 ALS training with explicit time-split validation (L13).

Input: October S10 events of the Silver runs that a PASSing Gold run consumed (same
``october_input`` + ``implicit_feedback`` builders as Gold, weights from ``config/ranking.json``).

  * split by time: train = Oct 1-24, validation = Oct 25-31 (October only, D-18)
  * StringIndexer fitted on train (``handleInvalid=skip``); mappings are kept as DataFrames
    (``user_index`` / ``item_index``), never as Python label lists
  * grid (D-18): rank {16, 32} x regParam {0.01, 0.1}, alpha 10, maxIter 10, implicitPrefs,
    coldStartStrategy=drop, seed 42 -> 4 fits; metrics ``RankingEvaluator`` ndcgAtK@10 and
    precisionAtK@10 on validation users via ``recommendForUserSubset`` (never ``recommendForAllUsers``)
  * fallback: any fit > 20 min -> the remaining rank-32 points are skipped (rank {16} only), recorded
  * refit the best on Oct 1-31, save ``ALSModel`` + mappings under ``MODEL_ROOT/als/<run_id>/``,
    write ``lake.gold.als_candidates`` Top-50 for S10 users with >= 3 October interactions
  * evidence ``evidence/eval/als-tuning-<run_id>.json``

All timings below were measured with ``spark.sql.iceberg.vectorization.enabled=false`` (P3A-C4).

    python -m adaptive_recommender.batch.train_als --gold-run-id <gold run_id> [--run-id <id>]
"""

from __future__ import annotations

import argparse
import itertools
import json
import sys
import time
from pathlib import Path
from typing import Any

from adaptive_recommender.batch import build_gold, lake, quality
from adaptive_recommender.batch.build_gold import OCTOBER_START

TRAIN_END = "2019-10-25 00:00:00"  # train < TRAIN_END <= validation (< 2019-11-01, guarded by october_input)
K = 10
TOP_N = 50
MIN_INTERACTIONS = 3
GRID_RANKS = (16, 32)
GRID_REG = (0.01, 0.1)
ALPHA = 10.0
MAX_ITER = 10
SEED = 42
FIT_LIMIT_SECONDS = 20 * 60
EVIDENCE_EVAL = Path("evidence/eval")


def grid() -> list[dict[str, Any]]:
    """Rank 16 first so the 20-minute fallback can drop the rank-32 points."""
    return [{"rank": r, "regParam": g, "alpha": ALPHA, "maxIter": MAX_ITER}
            for r, g in itertools.product(GRID_RANKS, GRID_REG)]


def index_frames(feedback):
    """Fit user/item StringIndexers on ``feedback``; return (indexed df, user_index df, item_index df)."""
    from pyspark.ml.feature import StringIndexer
    from pyspark.sql import functions as F

    df = feedback.select(F.col("user_id").cast("string").alias("user_id"),
                         F.col("product_id").cast("string").alias("product_key"), "rating", "interactions")
    u = StringIndexer(inputCol="user_id", outputCol="u", handleInvalid="skip").fit(df)
    i = StringIndexer(inputCol="product_key", outputCol="i", handleInvalid="skip").fit(df)
    indexed = i.transform(u.transform(df)).withColumn("u", F.col("u").cast("int")).withColumn("i", F.col("i").cast("int"))
    user_index = indexed.select("user_id", "u").distinct()
    item_index = (indexed.select(F.col("product_key").cast("long").alias("product_id"), "i").distinct())
    return indexed, user_index, item_index, (u, i)


def _fit(train, p: dict[str, Any]):
    from pyspark.ml.recommendation import ALS

    return ALS(userCol="u", itemCol="i", ratingCol="rating", implicitPrefs=True, rank=p["rank"],
               regParam=p["regParam"], alpha=p["alpha"], maxIter=p["maxIter"], coldStartStrategy="drop",
               nonnegative=False, seed=SEED).fit(train)


def _evaluate(model, val_users, truth) -> dict[str, float]:
    """ndcgAtK / precisionAtK@K over validation users (``truth``: u, labels array<double>)."""
    from pyspark.ml.evaluation import RankingEvaluator
    from pyspark.sql import functions as F

    recs = model.recommendForUserSubset(val_users.select("u"), K)
    pred = recs.select("u", F.transform("recommendations", lambda r: r["i"].cast("double")).alias("prediction"))
    joined = pred.join(truth, "u").select("prediction", "label").cache()
    try:
        out = {}
        for name in ("ndcgAtK", "precisionAtK"):
            out[name] = float(RankingEvaluator(metricName=name, k=K, predictionCol="prediction",
                                               labelCol="label").evaluate(joined))
        out["users_evaluated"] = joined.count()
        return out
    finally:
        joined.unpersist()


def tune(spark, train_fb, val_fb) -> dict[str, Any]:
    from pyspark.sql import functions as F

    train, user_index, item_index, _ = index_frames(train_fb)
    train = train.cache()
    n_train = train.count()
    val = (val_fb.select(F.col("user_id").cast("string").alias("user_id"),
                         F.col("product_id").cast("long").alias("product_id"))
           .join(user_index, "user_id").join(item_index, "product_id"))  # users and items known to train
    truth = val.groupBy("u").agg(F.collect_set(F.col("i").cast("double")).alias("label")).cache()
    val_users = truth.select("u")
    n_val_users = truth.count()
    n_val_pairs = val.count()
    val_raw = val_fb.count()
    points: list[dict[str, Any]] = []
    fallback = None
    for p in grid():
        if fallback and p["rank"] != GRID_RANKS[0]:
            points.append({**p, "skipped": f"fallback: a fit exceeded {FIT_LIMIT_SECONDS} s -> rank {{16}} only"})
            continue
        t0 = time.monotonic()
        model = _fit(train, p)
        fit_s = time.monotonic() - t0
        t1 = time.monotonic()
        metrics = _evaluate(model, val_users, truth)
        eval_s = time.monotonic() - t1
        points.append({**p, **metrics, "fit_seconds": round(fit_s, 1), "evaluate_seconds": round(eval_s, 1)})
        print(f"[als] {p} -> {metrics} fit {fit_s:.1f}s eval {eval_s:.1f}s", flush=True)
        if fit_s > FIT_LIMIT_SECONDS and not fallback:
            fallback = {"reason": f"fit took {fit_s:.1f}s > {FIT_LIMIT_SECONDS}s", "after": p}
    train.unpersist()
    truth.unpersist()
    done = [x for x in points if "ndcgAtK" in x]
    best = max(done, key=lambda x: (x["ndcgAtK"], x["precisionAtK"], -x["rank"], x["regParam"]))
    return {"points": points, "best": {k: best[k] for k in ("rank", "regParam", "alpha", "maxIter")},
            "best_metrics": {k: best[k] for k in ("ndcgAtK", "precisionAtK")}, "fallback": fallback,
            "train_pairs": n_train, "validation_users": n_val_users, "validation_pairs_known": n_val_pairs,
            "validation_pairs_all": val_raw}


def refit_and_publish(spark, tables: lake.LakeTables, full_fb, best: dict[str, Any], run_id: str, gold_run_id: str,
                      model_root: str, updated_at) -> dict[str, Any]:
    from pyspark.ml.recommendation import ALSModel
    from pyspark.sql import functions as F

    indexed, user_index, item_index, _ = index_frames(full_fb)
    indexed = indexed.cache()
    model = _fit(indexed, best)
    base = f"{model_root.rstrip('/')}/als/{run_id}"
    model.write().overwrite().save(f"{base}/model")
    user_index.write.mode("overwrite").parquet(f"{base}/user_index")
    item_index.write.mode("overwrite").parquet(f"{base}/item_index")
    reloaded = ALSModel.load(f"{base}/model")
    eligible = (indexed.groupBy("u", "user_id").agg(F.sum("interactions").alias("n"))
                .where(F.col("n") >= MIN_INTERACTIONS))
    n_eligible = eligible.count()
    recs = reloaded.recommendForUserSubset(eligible.select("u"), TOP_N)
    cand = (recs.select("u", F.posexplode("recommendations").alias("pos", "rec"))
            .select("u", (F.col("pos") + 1).alias("rank"), F.col("rec.i").alias("i"),
                    F.col("rec.rating").cast("double").alias("als_score"))
            .join(user_index, "u").join(item_index, "i")
            .select("user_id", "rank", "product_id", "als_score", F.lit(run_id).alias("model_run_id"),
                    F.lit(gold_run_id).alias("gold_run_id")))
    rows = build_gold.write_gold(spark, tables, "als_candidates", cand, run_id, "S10", updated_at)
    # reload check: the saved model gives the same scores as the in-memory one for a few users
    probe = eligible.select("u").limit(5)
    same = (sorted((r["u"], round(r["recommendations"][0]["rating"], 6)) for r in model.recommendForUserSubset(probe, 1).collect())
            == sorted((r["u"], round(r["recommendations"][0]["rating"], 6)) for r in reloaded.recommendForUserSubset(probe, 1).collect()))
    users_written = spark.table(tables.gold("als_candidates")).where(F.col("run_id") == run_id).select("user_id").distinct().count()
    indexed.unpersist()
    return {"model_path": f"{base}/model", "user_index_path": f"{base}/user_index",
            "item_index_path": f"{base}/item_index",
            "eligible_users": n_eligible, "candidate_rows": rows, "candidate_users": users_written,
            "model_reload_ok": bool(same), "rank": int(reloaded.rank)}


def main(argv: list[str] | None = None) -> int:
    from pyspark.sql import functions as F

    from adaptive_recommender.common.config import Settings

    settings = Settings.from_env()
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--gold-run-id", required=True)
    p.add_argument("--run-id", default=None)
    p.add_argument("--ranking-config", default="config/ranking.json")
    args = p.parse_args(argv)
    run_id = args.run_id or lake.new_run_id()
    weights = build_gold.load_als_weights(args.ranking_config)
    tables = lake.LakeTables(settings.lake_catalog)
    spark = lake.build_lake_spark(f"train-als-{run_id}", settings)
    clock = lake.Stopwatch()
    try:
        try:
            quality.require_gate(spark, tables, args.gold_run_id, "gold")
        except quality.GateNotPassed as exc:
            print(f"[als] REFUSED: {exc}", file=sys.stderr)
            return 3
        inp = build_gold.october_input(spark, tables, "S10")
        guard = build_gold.assert_october_only(inp)
        gates = {r: quality.require_gate(spark, tables, r, "silver")["check_run_id"] for r in guard["silver_run_ids"]}
        cut = F.lit(TRAIN_END).cast("timestamp")
        train_fb = build_gold.implicit_feedback(inp.where(F.col("event_time") < cut), weights)
        val_fb = build_gold.implicit_feedback(inp.where(F.col("event_time") >= cut), weights)
        full_fb = build_gold.implicit_feedback(inp, weights)
        clock.lap("input + guards")
        tuning = tune(spark, train_fb, val_fb)
        clock.lap("grid tuning")
        updated_at = lake.utc_now()
        published = refit_and_publish(spark, tables, full_fb, tuning["best"], run_id, args.gold_run_id,
                                      settings.model_root, updated_at)
        clock.lap("refit + candidates")
        gate = quality.run_als_checks(spark, tables, run_id, settings.model_root)
        clock.lap("quality gate")
        payload = {"job": "train_als", "task": "P3-T7", "run_id": run_id, "gold_run_id": args.gold_run_id,
                   "sample": "S10", "split": {"train": f"{OCTOBER_START} <= event_time < {TRAIN_END}",
                                              "validation": f"{TRAIN_END} <= event_time < 2019-11-01 00:00:00"},
                   "input": guard, "silver_gates": gates, "k": K, "seed": SEED, "grid_spec": grid(),
                   "interaction_weights": weights, "evaluation": {
                       "truth": "validation (user, product) pairs whose user and product are in the train index",
                       "recommendations": "recommendForUserSubset, top-10, train-seen items not filtered"},
                   **tuning, "published": published, "quality_gate": gate,
                   "iceberg_vectorization_enabled": False,
                   "spark_conf": {k: v for k, v in spark.sparkContext.getConf().getAll()
                                  if k in ("spark.master", "spark.driver.memory", "spark.sql.shuffle.partitions")},
                   "runtime_seconds": clock.marks, "runtime_seconds_total": clock.total, "ok": gate["passed"]}
        EVIDENCE_EVAL.mkdir(parents=True, exist_ok=True)
        path = EVIDENCE_EVAL / f"als-tuning-{run_id}.json"
        path.write_text(json.dumps(payload, indent=2, default=str) + "\n", encoding="utf-8")
        lake.write_manifest(f"als-{run_id}", payload)
        print(f"[als] best {tuning['best']} {tuning['best_metrics']}; candidates {published['candidate_rows']} "
              f"for {published['candidate_users']} users; tuning JSON: {path.as_posix()} ; "
              f"{'ALS OK' if gate['passed'] else 'ALS FAILED (quality gate)'}")
        return 0 if gate["passed"] else 1
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
