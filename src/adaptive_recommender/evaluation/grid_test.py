"""P6-T4/T5 and the test runs: weight grid on VALIDATION, the two TEST evaluations, Time-to-Adapt.

* ``grid`` (T5): the frozen plan grid ``w_intent {0.2,0.35,0.5,0.65} x w_pop {0.05,0.1,0.2} x w_brand {0,0.05}`` with
  ``w_als = 1 - rest`` and half-life ``{5,10,30}`` minutes (72 configs, none skipped: ``w_als`` is never negative), scored for the
  production system ``als_session_expansion`` on the validation split only. Chosen by NDCG@10 over all points, ties -> higher
  category_shift NDCG@10, then the smaller config id. The chosen config is written to ``config/ranking.json`` (new
  ``config_version``) and ``evidence/eval/chosen-config.json`` (the marker the test stage requires). The hypothesis config stays in
  ``config/ranking.hypothesis.json``. The grid is NOT extended after seeing validation results (P6A-C1).
* ``test`` (T6 / protocol): refuses before the chosen config exists; each of ``chosen`` and ``hypothesis`` may run exactly ONCE
  (counter in ``evidence/eval/test-runs.json``, logged); scores all five systems under that config, with the pinned points run.
  Time-to-Adapt (T4) is computed from the same test scoring (no extra read of the test split).

All stages use ONE pinned points run (P6A-C2) so the grid and both test runs see identical points.
"""

from __future__ import annotations

import argparse
import json
import statistics
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from adaptive_recommender.batch import build_gold, lake
from adaptive_recommender.common import scoring
from adaptive_recommender.evaluation import metrics, run_eval, scorers

POINTS_RUN = "20261201T064027Z"  # P6A-C2: the ONE points run used by the grid and both test runs
HYPOTHESIS_PATH = "config/ranking.hypothesis.json"
CHOSEN_PATH = "config/ranking.json"
CHOSEN_MARKER = run_eval.EVAL_DIR / "chosen-config.json"
TEST_COUNTER = run_eval.EVAL_DIR / "test-runs.json"
CHOSEN_VERSION = "2026-12-01-p6-validated"
GRID = {"w_intent": (0.2, 0.35, 0.5, 0.65), "w_pop": (0.05, 0.1, 0.2), "w_brand": (0.0, 0.05), "half_life": (5, 10, 30)}
TTA_MIN_EVENTS = 6
TTA_TARGET_COUNT = 3  # >= 3 of the Top-10 in the session's eventual dominant category


# ------------------------------------------------------------------ grid
def grid_configs(base_raw: dict[str, Any]) -> list[tuple[str, dict[str, Any], dict[str, float]]]:
    """``[(config_id, raw config, params)]`` for the frozen grid (negative ``w_als`` would be skipped)."""
    out = []
    for wi in GRID["w_intent"]:
        for wp in GRID["w_pop"]:
            for wb in GRID["w_brand"]:
                als = round(1.0 - wi - wp - wb, 10)
                if als < 0:
                    continue
                for hl in GRID["half_life"]:
                    raw = json.loads(json.dumps(base_raw))
                    cid = f"wi{wi}_wp{wp}_wb{wb}_hl{hl}"
                    raw.update(weights={"als": als, "session_intent": wi, "popularity": wp, "brand": wb},
                               intent_half_life_minutes=hl, config_version=cid)
                    out.append((cid, raw, {"w_als": als, "w_intent": wi, "w_pop": wp, "w_brand": wb, "half_life": hl}))
    return out


def choose_best(rows: list[dict[str, Any]]) -> dict[str, Any]:
    """Highest NDCG@10 (all points); tie -> higher category_shift NDCG@10; then the smaller config id."""
    return sorted(rows, key=lambda r: (-round(r["ndcg10_all"], 12), -round(r["ndcg10_category_shift"], 12), r["config_id"]))[0]


def chosen_config_raw(base_raw: dict[str, Any], best: dict[str, Any]) -> dict[str, Any]:
    raw = json.loads(json.dumps(base_raw))
    raw.update(config_version=CHOSEN_VERSION,
               weights={"als": best["w_als"], "session_intent": best["w_intent"], "popularity": best["w_pop"], "brand": best["w_brand"]},
               intent_half_life_minutes=best["half_life"])
    raw["selection"] = {"method": "plan2 section 6 / P6-T5: grid on the validation split, NDCG@10 (all points), tie -> category_shift NDCG@10",
                        "validation_ndcg10_all": best["ndcg10_all"], "validation_ndcg10_category_shift": best["ndcg10_category_shift"],
                        "points_run_id": POINTS_RUN, "decision": "D-30"}
    return raw


def run_grid(spark: Any, settings: Any, args: argparse.Namespace) -> dict[str, Any]:
    from pyspark.sql import functions as F

    tables = lake.LakeTables(settings.lake_catalog)
    clock = lake.Stopwatch()
    guards = run_eval.leakage_guards(spark, tables, args.gold_run_id, args.als_run_id)
    pts, n_points = load_pinned_points(spark, tables, args.points_run_id)
    clock.lap("guards + points")
    catalog, _ = run_eval.load_catalog(spark, tables, args.gold_run_id)
    base_raw = json.loads(Path(HYPOTHESIS_PATH).read_text(encoding="utf-8"))
    configs = grid_configs(base_raw)
    print(f"[grid] {len(configs)} configs on the validation split of points run {args.points_run_id} ({n_points} points in the run)", flush=True)
    inputs = run_eval.scoring_inputs(spark, tables, pts, "validation", args.gold_run_id, args.als_run_id)
    res = run_eval.score_points(spark, inputs, catalog, [(cid, raw) for cid, raw, _ in configs], ["als_session_expansion"], top_k=0)
    flags = pts.where(F.col("split") == "validation").select("point_id", "category_shift")
    ndcg = F.when((F.col("target_rank") >= 1) & (F.col("target_rank") <= 10), 1.0 / F.log2(F.col("target_rank") + 1.0)).otherwise(0.0)
    hit = F.when((F.col("target_rank") >= 1) & (F.col("target_rank") <= 10), 1.0).otherwise(0.0)
    agg = (res.join(flags, "point_id").withColumn("ndcg", ndcg).withColumn("hit", hit)
           .groupBy("config_id").agg(F.count(F.lit(1)).alias("n_points"), F.avg("ndcg").alias("ndcg10_all"), F.avg("hit").alias("hitrate10_all"),
                                     (F.sum(F.when(F.col("category_shift"), F.col("ndcg")).otherwise(0.0)) /
                                      F.sum(F.when(F.col("category_shift"), 1).otherwise(0))).alias("ndcg10_category_shift"),
                                     F.sum(F.when(F.col("category_shift"), 1).otherwise(0)).alias("n_category_shift")).collect())
    clock.lap("grid scoring")
    params = {cid: p for cid, _, p in configs}
    rows = [{"config_id": r["config_id"], **params[r["config_id"]], "n_points": int(r["n_points"]), "n_category_shift": int(r["n_category_shift"]),
             "ndcg10_all": float(r["ndcg10_all"]), "hitrate10_all": float(r["hitrate10_all"]),
             "ndcg10_category_shift": float(r["ndcg10_category_shift"])} for r in agg]
    assert len(rows) == len(configs), f"{len(rows)} grid rows for {len(configs)} configs"
    best = choose_best(rows)
    hyp = next(r for r in rows if r["config_id"] == "wi0.35_wp0.1_wb0.05_hl10")  # the hypothesis config is a grid point
    payload = {"run_id": args.run_id, "task": "P6-T5", "split": "validation", "test_split_read": False, "points_run_id": args.points_run_id,
               "system": "als_session_expansion", "grid": {k: list(v) for k, v in GRID.items()}, "configs": len(configs),
               "selection_rule": "max NDCG@10 over all validation points; tie -> higher category_shift NDCG@10; then smaller config id",
               "rows": sorted(rows, key=lambda r: -r["ndcg10_all"]), "chosen": best, "hypothesis_grid_point": hyp,
               "hypothesis_reproduces_checkpoint": {"checkpoint_ndcg10_als_session_expansion": 0.0922, "grid_value": hyp["ndcg10_all"]},
               "inputs": guards, "runtime_seconds": clock.marks, "runtime_seconds_total": clock.total, "iceberg_vectorization_enabled": False,
               "container_mem_available_mb": run_eval.host_free_memory_mb(), "created_at": datetime.now(timezone.utc).isoformat()}
    out = run_eval.EVAL_DIR / f"grid-{args.run_id}.json"
    run_eval.EVAL_DIR.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    chosen_raw = chosen_config_raw(base_raw, best)
    Path(CHOSEN_PATH).write_text(json.dumps(chosen_raw, indent=2) + "\n", encoding="utf-8")
    CHOSEN_MARKER.write_text(json.dumps({"config_version": CHOSEN_VERSION, "chosen_from_grid_run": args.run_id, "points_run_id": args.points_run_id,
                                         "params": {k: best[k] for k in ("w_als", "w_intent", "w_pop", "w_brand", "half_life")},
                                         "validation_ndcg10_all": best["ndcg10_all"], "decision": "D-30",
                                         "written_at": datetime.now(timezone.utc).isoformat()}, indent=2) + "\n", encoding="utf-8")
    stamp = lake.utc_now()
    result_rows = [("validation", "als_session_expansion", r["config_id"], seg, "NDCG", 10, float(r[key]), None, None, int(r["n_points"]), 0)
                   for r in rows for seg, key in (("all", "ndcg10_all"), ("category_shift", "ndcg10_category_shift"))]
    res_df = spark.createDataFrame(result_rows, "split string, system string, config_version string, segment string, metric string, k int, "
                                                "value double, ci_low double, ci_high double, n_points int, n_sessions int")
    build_gold.write_gold(spark, tables, "eval_results", res_df, args.run_id, "S10", stamp)
    print(f"[grid] chosen {best['config_id']} NDCG@10 {best['ndcg10_all']:.4f} (category_shift {best['ndcg10_category_shift']:.4f}); "
          f"hypothesis grid point {hyp['ndcg10_all']:.4f}; config/ranking.json written; marker {CHOSEN_MARKER}", flush=True)
    return payload


def load_pinned_points(spark: Any, tables: lake.LakeTables, points_run_id: str) -> tuple[Any, int]:
    from pyspark.sql import functions as F

    pts = spark.table(tables.gold("eval_points")).where(F.col("run_id") == points_run_id).cache()
    n = pts.count()
    assert n > 0, f"no eval_points for run {points_run_id}"
    return pts, n


# ------------------------------------------------------------------ test
def check_test_allowed(label: str, config_path: str) -> dict[str, Any]:
    """Refusals (raise ``PermissionError``) and the counter. Returns the state to record for this run."""
    if not CHOSEN_MARKER.is_file():
        raise PermissionError("REFUSED: the test split cannot be evaluated before the chosen config exists (run `--stage grid` first)")
    marker = json.loads(CHOSEN_MARKER.read_text(encoding="utf-8"))
    version = json.loads(Path(config_path).read_text(encoding="utf-8"))["config_version"]
    expected = marker["config_version"] if label == "chosen" else "2026-11-29-hypothesis"
    if version != expected:
        raise PermissionError(f"REFUSED: {config_path} has config_version {version!r}, expected {expected!r} for label {label!r}")
    counter = json.loads(TEST_COUNTER.read_text(encoding="utf-8")) if TEST_COUNTER.is_file() else {"runs": []}
    used = [r for r in counter["runs"] if r["label"] == label and r.get("status") != "aborted_before_reading_test_split"]
    if used:
        raise PermissionError(f"REFUSED: the test split was already evaluated for label {label!r} (run {used[0]['run_id']}); "
                              f"the protocol allows exactly one test run per config")
    return counter


def time_to_adapt(df: Any, sessions: Any, catalog: scorers.Catalog) -> dict[str, Any]:
    """P6-T4: for category_shift sessions with >= 6 events, the smallest prefix length at which >= 3 of the Top-10 belong to the
    session's eventual dominant category (``None`` = unreachable within the observed prefixes). Per system: median over reached
    sessions, % reached within 5 events (of all sessions), unreachable counted explicitly."""
    by_session = {s["user_session"]: s for s in sessions}
    out: dict[str, Any] = {}
    for system, d in df[df["system"].isin(["als", "als_session_expansion"])].groupby("system"):
        reached: list[int] = []
        unreachable = 0
        considered = 0
        for session, g in d.groupby("user_session"):
            info = by_session.get(session)
            if info is None:
                continue
            considered += 1
            g = g.assign(position=g["point_id"].str.rsplit("#", n=1).str[1].astype(int)).sort_values("position")
            found = None
            for r in g.itertuples(index=False):
                cats = [catalog.products[int(i)].category_key for i in r.top_items if int(i) in catalog.products]
                if sum(1 for c in cats if c == info["eventual_dominant"]) >= TTA_TARGET_COUNT:
                    found = int(r.position) - 1  # prefix length
                    break
            if found is None:
                unreachable += 1
            else:
                reached.append(found)
        out[system] = {"sessions": considered, "reached": len(reached), "unreachable": unreachable,
                       "median_prefix_length_reached": statistics.median(reached) if reached else None,
                       "pct_reached_within_5_events": (100.0 * sum(1 for x in reached if x <= 5) / considered) if considered else None,
                       "pct_unreachable": (100.0 * unreachable / considered) if considered else None}
    out["definition"] = (f"category_shift sessions with >= {TTA_MIN_EVENTS} events; prefix length at which >= {TTA_TARGET_COUNT} of the Top-10 are in the "
                         "session's eventual dominant category (over the observed events, max 11)")
    return out


def tta_sessions(spark: Any, pts: Any, session_weights: dict[str, float]) -> list[dict[str, Any]]:
    """Test sessions with >= 6 events whose eventual dominant category differs from the user's October favourite."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    last = (pts.where(F.col("split") == "test")
            .withColumn("maxpos", F.max("position").over(Window.partitionBy("user_session")))
            .where((F.col("position") == F.col("maxpos")) & (F.col("maxpos") >= TTA_MIN_EVENTS))
            .select("user_session", "favorite_category_key", "prefix_events", "target_category_key", "target_event_type").collect())
    sessions = []
    for r in last:
        events = [{"category_key": e["category_key"], "event_type": e["event_type"]} for e in r["prefix_events"]]
        events.append({"category_key": r["target_category_key"], "event_type": r["target_event_type"]})
        dom = scorers.dominant_category(events, session_weights)
        if dom is not None and r["favorite_category_key"] is not None and dom != r["favorite_category_key"]:
            sessions.append({"user_session": r["user_session"], "eventual_dominant": dom})
    return sessions


def run_test(spark: Any, settings: Any, args: argparse.Namespace) -> dict[str, Any]:
    label = args.test_label
    config_path = CHOSEN_PATH if label == "chosen" else HYPOTHESIS_PATH
    counter = check_test_allowed(label, config_path)

    from pyspark.sql import functions as F

    tables = lake.LakeTables(settings.lake_catalog)
    clock = lake.Stopwatch()
    cfg_raw = json.loads(Path(config_path).read_text(encoding="utf-8"))
    cfg = scoring.parse_ranking_config(cfg_raw)
    guards = run_eval.leakage_guards(spark, tables, args.gold_run_id, args.als_run_id)  # infrastructure/gate failures happen before the count
    started = datetime.now(timezone.utc).isoformat()
    counter["runs"].append({"label": label, "run_id": args.run_id, "config_path": config_path, "points_run_id": args.points_run_id,
                            "started_at": started, "status": "started"})
    TEST_COUNTER.write_text(json.dumps(counter, indent=2) + "\n", encoding="utf-8")  # counted right before the test split is read
    print(f"[test] TEST-RUN COUNTER: label={label} run_id={args.run_id}; test runs so far: {len(counter['runs'])} "
          f"({', '.join(r['label'] for r in counter['runs'])})", flush=True)
    pts, n_points = load_pinned_points(spark, tables, args.points_run_id)
    late = pts.where(F.expr("exists(prefix_events, e -> e.event_time >= t_ref)")).count()
    assert late == 0, f"leakage: {late} prefix events are not earlier than t_ref"
    clock.lap("guards + points")
    catalog, catalog_size = run_eval.load_catalog(spark, tables, args.gold_run_id)
    systems = list(scorers.SYSTEMS)
    inputs = run_eval.scoring_inputs(spark, tables, pts, "test", args.gold_run_id, args.als_run_id)
    results = run_eval.score_points(spark, inputs, catalog, [(cfg.config_version, cfg_raw)], systems, top_k=10).toPandas()
    clock.lap("scoring")
    df = results.merge(run_eval.point_frame(pts, "test"), on="point_id", how="left")
    rows = metrics.evaluate(df)
    ceiling = metrics.pool_ceiling(df)
    cov = metrics.coverage({s: [x for x in d["top_items"] if x is not None] for s, d in df.groupby("system")}, catalog_size)
    tta = time_to_adapt(df, tta_sessions(spark, pts, cfg.session_weights), catalog)
    clock.lap("metrics + time-to-adapt")
    info = json.loads(next(run_eval.EVAL_DIR.glob(f"eval-{args.points_run_id}.json")).read_text(encoding="utf-8"))["points"]
    payload = {"run_id": args.run_id, "task": "P6-test", "split": "test", "test_label": label, "test_run_number": len(counter["runs"]),
               "config_version": cfg.config_version, "config": cfg_raw, "config_path": config_path, "points_run_id": args.points_run_id,
               "protocol": "plan2 section 6 (frozen)", "systems": systems, "ks": list(metrics.KS),
               "bootstrap": {"resamples": metrics.N_BOOT, "seed": metrics.SEED, "unit": "sessions"}, "inputs": guards, "points": info,
               "n_test_points": int(len(df["point_id"].unique())), "metrics": rows, "candidate_pool_ceiling": ceiling, "coverage": cov,
               "time_to_adapt": tta, "routes": {s: d["route"].value_counts().to_dict() for s, d in df.groupby("system")},
               "runtime_seconds": clock.marks, "runtime_seconds_total": clock.total, "iceberg_vectorization_enabled": False,
               "container_mem_available_mb": run_eval.host_free_memory_mb(), "created_at": datetime.now(timezone.utc).isoformat()}
    out = run_eval.EVAL_DIR / f"eval-{args.run_id}.json"
    out.write_text(json.dumps(payload, indent=2, default=str) + "\n", encoding="utf-8")
    counter["runs"][-1].update({"status": "completed", "result": str(out), "finished_at": datetime.now(timezone.utc).isoformat()})
    TEST_COUNTER.write_text(json.dumps(counter, indent=2) + "\n", encoding="utf-8")
    stamp = lake.utc_now()
    result_rows = [("test", r["system"], cfg.config_version, r["segment"], r["metric"], int(r["k"]), float(r["value"]), float(r["ci_low"]),
                    float(r["ci_high"]), int(r["n_points"]), int(r["n_sessions"])) for r in rows]
    res_df = spark.createDataFrame(result_rows, "split string, system string, config_version string, segment string, metric string, k int, "
                                                "value double, ci_low double, ci_high double, n_points int, n_sessions int")
    build_gold.write_gold(spark, tables, "eval_results", res_df, args.run_id, "S10", stamp)
    print(f"[test] {label}: {len(rows)} metric rows; recorded {out}", flush=True)
    return payload
