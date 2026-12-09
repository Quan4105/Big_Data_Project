"""P6 offline evaluation runner (plan2 section 6, frozen protocol).

    python -m adaptive_recommender.evaluation.run_eval --stage validation [--config config/ranking.hypothesis.json]

Stage ``validation`` (P6-A checkpoint): leakage guards -> prediction points (T1) -> five systems scored through
``common/scoring.py`` (T2) on the VALIDATION split only -> metrics with bootstrap CIs, candidate-pool ceiling, coverage (T3) ->
``evidence/eval/eval-<run_id>.json`` and ``gold.eval_points`` / ``gold.eval_results``. The test split is never read by this stage.

Inputs are October only: Gold run ``--gold-run-id`` (popularity, category lists, brand shares, favourite categories) and ALS run
``--als-run-id`` (Top-50 candidates). November Silver is read only to build the points. Runs with spark.sql.iceberg.vectorization.enabled=false.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from adaptive_recommender.batch import build_gold, lake, quality
from adaptive_recommender.common import scoring
from adaptive_recommender.evaluation import metrics, points as points_mod, scorers

GOLD_RUN = "20261130T085535Z"
ALS_RUN = "20261130T122844Z"
OCTOBER_END = "2019-11-01 00:00:00"
GLOBAL_POPULAR_SIZE = 200
CATEGORY_LIST_SIZE = 20
EVAL_DIR = Path("evidence/eval")
RESULT_SCHEMA = ("point_id string, user_session string, config_id string, system string, target_rank int, pool_size int, "
                 "route string, top_items array<bigint>")


def leakage_guards(spark: Any, tables: lake.LakeTables, gold_run_id: str, als_run_id: str) -> dict[str, Any]:
    """Models and popularity must come from October inputs only (plan2 section 6): asserted and returned for the log."""
    from pyspark.sql import functions as F

    gold_gate = quality.require_gate(spark, tables, gold_run_id, "gold")
    als_gate = quality.require_gate(spark, tables, als_run_id, "als")
    cand = spark.table(tables.gold("als_candidates")).where(F.col("run_id") == als_run_id)
    sources = [r[0] for r in cand.select("gold_run_id").distinct().collect()]
    assert sources == [gold_run_id], f"ALS run {als_run_id} was built from {sources}, not Gold run {gold_run_id}"
    last = (spark.table(tables.gold("user_profiles")).where(F.col("run_id") == gold_run_id)
            .agg(F.date_format(F.max("last_event_time"), "yyyy-MM-dd HH:mm:ss")).collect()[0][0])
    assert last < OCTOBER_END, f"Gold run {gold_run_id} contains events up to {last} (not October only)"
    return {"gold_run_id": gold_run_id, "als_run_id": als_run_id, "gold_gate": gold_gate["check_run_id"],
            "als_gate": als_gate["check_run_id"], "als_built_from_gold_run": sources[0],
            "gold_max_event_time": last, "gold_is_october_only": True,
            "november_tables_read_by_scoring": "none (scoring reads Gold run + ALS run + eval_points only)"}


def load_catalog(spark: Any, tables: lake.LakeTables, gold_run_id: str) -> tuple[scorers.Catalog, int]:
    """October popularity, category lists (top 20) and the global list (top 200) from the Gold run, as plain Python lookups."""
    from pyspark.sql import functions as F

    ps = spark.table(tables.gold("product_stats")).where(F.col("run_id") == gold_run_id)
    products = {int(r["product_id"]): scorers.ProductMeta(r["category_key"], r["brand"], float(r["popularity_score"]))
                for r in ps.select("product_id", "category_key", "brand", "popularity_score").collect()}
    glob = [int(r["product_id"]) for r in ps.orderBy(F.desc("popularity_score"), F.desc("event_count"), F.asc("product_id"))
            .select("product_id").limit(GLOBAL_POPULAR_SIZE).collect()]
    cp = (spark.table(tables.gold("category_popularity")).where((F.col("run_id") == gold_run_id) & (F.col("rank") <= CATEGORY_LIST_SIZE))
          .orderBy("category_key", "rank").select("category_key", "product_id").collect())
    lists: dict[str, list[int]] = {}
    for r in cp:
        lists.setdefault(r["category_key"], []).append(int(r["product_id"]))
    return scorers.Catalog(products, lists, glob), len(products)


def scoring_inputs(spark: Any, tables: lake.LakeTables, points: Any, split: str, gold_run_id: str, als_run_id: str) -> Any:
    """Points of one split + the user's ALS Top-50 and October brand shares as compact arrays (one row per point)."""
    from pyspark.sql import functions as F

    pts = points.where(F.col("split") == split)
    users = pts.select("user_id").distinct()
    cand = (spark.table(tables.gold("als_candidates")).where(F.col("run_id") == als_run_id)
            .join(F.broadcast(users), "user_id", "left_semi")
            .groupBy("user_id").agg(F.sort_array(F.collect_list(F.struct("rank", "product_id", "als_score"))).alias("c"))
            .select("user_id", F.expr("transform(c, x -> x.product_id)").alias("cand_ids"),
                    F.expr("transform(c, x -> x.als_score)").alias("cand_scores")))
    brand = (spark.table(tables.gold("user_brand_affinity")).where(F.col("run_id") == gold_run_id)
             .join(F.broadcast(users), "user_id", "left_semi")
             .groupBy("user_id").agg(F.collect_list(F.struct("brand", "share")).alias("b"))
             .select("user_id", F.expr("transform(b, x -> x.brand)").alias("brand_names"),
                     F.expr("transform(b, x -> x.share)").alias("brand_shares")))
    return (pts.join(cand, "user_id", "left").join(brand, "user_id", "left")
            .select("point_id", "user_id", "user_session", "t_ref", "target_product_id", "prefix_events", "cand_ids", "cand_scores",
                    "brand_names", "brand_shares"))


def make_scoring_udf(catalog_bc: Any, configs: list[tuple[str, dict[str, Any]]], systems: list[str], top_k: int):
    """``applyInPandas`` body: features of each point are computed ONCE, then every config x system is scored from them."""
    import pandas as pd

    def to_dt(value: Any) -> datetime:
        ts = value.to_pydatetime() if hasattr(value, "to_pydatetime") else value
        return ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc)

    def fn(pdf: pd.DataFrame) -> pd.DataFrame:
        catalog = catalog_bc.value
        cfgs = [(cid, scoring.parse_ranking_config(raw)) for cid, raw in configs]
        weights = cfgs[0][1].session_weights  # session weights do not vary across the grid
        out = []
        for r in pdf.itertuples(index=False):
            prefix = [{"event_time": to_dt(e["event_time"]), "event_type": e["event_type"], "category_key": e["category_key"]}
                      for e in (r.prefix_events if r.prefix_events is not None else [])]
            names = list(r.brand_names) if r.brand_names is not None else []
            shares = list(r.brand_shares) if r.brand_shares is not None else []
            feats = scorers.point_features(to_dt(r.t_ref), prefix, list(r.cand_ids) if r.cand_ids is not None else [],
                                           list(r.cand_scores) if r.cand_scores is not None else [], dict(zip(names, shares)), weights)
            for cid, cfg in cfgs:
                for row in scorers.score_point(systems, feats, int(r.target_product_id), cfg, catalog, top_k):
                    out.append({"point_id": r.point_id, "user_session": r.user_session, "config_id": cid, "system": row["system"],
                                "target_rank": row["target_rank"], "pool_size": row["pool_size"], "route": row["route"],
                                "top_items": row["top_items"]})
        return pd.DataFrame(out, columns=["point_id", "user_session", "config_id", "system", "target_rank", "pool_size", "route",
                                          "top_items"])

    return fn


def score_points(spark: Any, inputs: Any, catalog: scorers.Catalog, configs: list[tuple[str, dict[str, Any]]], systems: list[str],
                 top_k: int = 0) -> Any:
    bc = spark.sparkContext.broadcast(catalog)
    return inputs.groupBy("user_session").applyInPandas(make_scoring_udf(bc, configs, systems, top_k), RESULT_SCHEMA)


def point_frame(points: Any, split: str) -> Any:
    """Segment columns of the split's points as pandas (small)."""
    from pyspark.sql import functions as F

    return (points.where(F.col("split") == split)
            .select("point_id", "user_id", "category_shift", "same_category", "target_event_type").toPandas())


def host_free_memory_mb() -> int | None:
    """Host-side free memory is recorded by the wrapper; inside the container only the VM's view is available."""
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            if line.startswith("MemAvailable:"):
                return int(line.split()[1]) // 1024
    except OSError:
        return None
    return None


def run_validation(spark: Any, settings: Any, args: argparse.Namespace) -> dict[str, Any]:
    from pyspark.sql import functions as F

    tables = lake.LakeTables(settings.lake_catalog)
    clock = lake.Stopwatch()
    cfg_raw = json.loads(Path(args.config).read_text(encoding="utf-8"))
    cfg = scoring.parse_ranking_config(cfg_raw)
    guards = leakage_guards(spark, tables, args.gold_run_id, args.als_run_id)
    print("[eval] leakage guards passed:", json.dumps(guards), flush=True)
    clock.lap("guards")
    pts, info = points_mod.build_eval_points(spark, tables, args.gold_run_id, args.als_run_id, cfg.session_weights)
    stamp = lake.utc_now()
    written = points_mod.write_eval_points(spark, tables, pts, args.run_id, stamp)
    pts = spark.table(tables.gold("eval_points")).where(F.col("run_id") == args.run_id).cache()
    print(f"[eval] eval_points written: {written} rows; leakage assertion: {json.dumps(info['leakage_assertion'])}", flush=True)
    print("[eval] points:", json.dumps({k: info[k] for k in ("eligible_warm_sessions", "threshold_T", "sampled_sessions", "points_total",
                                                              "points_validation", "points_test", "sessions_validation", "sessions_test")}), flush=True)
    clock.lap("points")
    catalog, catalog_size = load_catalog(spark, tables, args.gold_run_id)
    clock.lap("catalog")
    systems = list(scorers.SYSTEMS)
    inputs = scoring_inputs(spark, tables, pts, "validation", args.gold_run_id, args.als_run_id)
    results = score_points(spark, inputs, catalog, [(cfg.config_version, cfg_raw)], systems, top_k=10).toPandas()
    clock.lap("scoring")
    seg = point_frame(pts, "validation")
    df = results.merge(seg, on="point_id", how="left")
    rows = metrics.evaluate(df)
    ceiling = metrics.pool_ceiling(df)
    top10 = {s: [x for x in d["top_items"] if x is not None] for s, d in df.groupby("system")}
    cov = metrics.coverage(top10, catalog_size)
    clock.lap("metrics")
    payload = {
        "run_id": args.run_id, "task": "P6-A", "split": "validation", "test_split_read": False,
        "config_version": cfg.config_version, "config": cfg_raw, "config_path": args.config,
        "protocol": "plan2 section 6 (frozen)", "systems": systems, "ks": list(metrics.KS), "bootstrap": {"resamples": metrics.N_BOOT, "seed": metrics.SEED, "unit": "sessions"},
        "inputs": guards, "points": info, "catalog": {"products": catalog_size, "global_popular_size": len(catalog.global_popular),
                                                       "categories_with_lists": len(catalog.category_popular)},
        "metrics": rows, "candidate_pool_ceiling": ceiling, "coverage": cov,
        "cold_users": {"sessions_cold": info["cold_users"]["sessions_cold"], "points_cold_all_sessions": info["cold_users"]["points_cold"],
                       "sessions_warm_eligible": info["eligible_warm_sessions"],
                       "share_cold_sessions": info["cold_users"]["sessions_cold"] / (info["cold_users"]["sessions_cold"] + info["eligible_warm_sessions"]),
                       "note": "coverage statistics only: no metrics for cold users (no October candidates); population counts before sampling"},
        "routes": {s: d["route"].value_counts().to_dict() for s, d in df.groupby("system")},
        "runtime_seconds": clock.marks, "runtime_seconds_total": clock.total, "iceberg_vectorization_enabled": False,
        "container_mem_available_mb": host_free_memory_mb(), "created_at": datetime.now(timezone.utc).isoformat(),
        "note_cold_users": "cold users = November S10 sessions (>= 2 events) of users without ALS candidates; counts only",
    }
    EVAL_DIR.mkdir(parents=True, exist_ok=True)
    out = EVAL_DIR / f"eval-{args.run_id}.json"
    out.write_text(json.dumps(payload, indent=2, default=str) + "\n", encoding="utf-8")
    result_rows = [("validation", r["system"], cfg.config_version, r["segment"], r["metric"], int(r["k"]), float(r["value"]),
                    float(r["ci_low"]), float(r["ci_high"]), int(r["n_points"]), int(r["n_sessions"])) for r in rows]
    res_df = spark.createDataFrame(result_rows, "split string, system string, config_version string, segment string, "
                                                "metric string, k int, value double, ci_low double, ci_high double, n_points int, n_sessions int")
    build_gold.write_gold(spark, tables, "eval_results", res_df, args.run_id, points_mod.SAMPLE, stamp)
    print(f"[eval] metrics: {len(rows)} rows; recorded {out}; gold.eval_results written", flush=True)
    return payload


def main(argv: list[str] | None = None) -> int:
    from adaptive_recommender.common.config import Settings

    settings = Settings.from_env()
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--stage", choices=("validation", "grid", "test"), required=True)
    p.add_argument("--points-run-id", default="20261201T064027Z", help="the ONE pinned points run used by grid and test (P6A-C2)")
    p.add_argument("--test-label", choices=("chosen", "hypothesis"), default=None, help="test stage: which config (each exactly once)")
    p.add_argument("--run-id", default=lake.new_run_id())
    p.add_argument("--gold-run-id", default=GOLD_RUN)
    p.add_argument("--als-run-id", default=ALS_RUN)
    p.add_argument("--config", default="config/ranking.hypothesis.json")
    args = p.parse_args(argv)
    spark = lake.build_lake_spark(f"eval-{args.stage}-{args.run_id}", settings)
    try:
        if args.stage == "validation":
            payload = run_validation(spark, settings, args)
        else:
            from adaptive_recommender.evaluation import grid_test

            if args.stage == "test" and not args.test_label:
                print("[eval] REFUSED: --test-label chosen|hypothesis is required for the test stage", file=sys.stderr)
                return 4
            payload = grid_test.run_grid(spark, settings, args) if args.stage == "grid" else grid_test.run_test(spark, settings, args)
        print(f"[eval] done in {payload['runtime_seconds_total']} s", flush=True)
        return 0
    except PermissionError as exc:
        print(f"[eval] {exc}", file=sys.stderr)
        return 4
    except AssertionError as exc:
        print(f"[eval] ASSERTION FAILED: {exc}", file=sys.stderr)
        return 3
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
