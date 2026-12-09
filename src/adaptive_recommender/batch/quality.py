"""P3-T3 fail-closed quality gate (Plan 2 D-11).

Declarative checks run after Silver (per Silver run_id) and after Gold (per Gold run_id).
Every result is appended to ``lake.quality.check_results(run_id, layer, check, status,
observed, threshold, checked_at, check_run_id)``. A gate PASSES only if its most recent
check run for (run_id, layer) has at least one row and no ``FAIL``. Downstream jobs call
:func:`require_gate` and refuse to run otherwise (``gold`` needs the Silver gate of every
Silver run it reads; ``seed-cassandra`` needs the Gold gate).

    python -m adaptive_recommender.batch.quality --layer silver --run-id <silver run_id>
    python -m adaptive_recommender.batch.quality --layer gold --run-id <gold run_id>

Exit code 1 if any check fails.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from dataclasses import dataclass
from typing import Any, Iterable, Mapping

from adaptive_recommender.batch import lake
from adaptive_recommender.common.lake_rules import CONTRACT_EVENT_TYPES, OCTOBER_END

GOLD_TABLES = ("product_stats", "category_popularity", "user_profiles", "user_category_long", "user_brand_affinity",
               "implicit_feedback")


@dataclass(frozen=True)
class CheckResult:
    check: str
    status: str  # PASS | FAIL
    observed: str
    threshold: str


class GateNotPassed(RuntimeError):
    pass


def _check(name: str, observed: Any, ok: bool, threshold: str) -> CheckResult:
    return CheckResult(name, "PASS" if ok else "FAIL", str(observed), threshold)


def zero(name: str, observed: int) -> CheckResult:
    return _check(name, observed, int(observed) == 0, "== 0")


# ------------------------------------------------------------------ recording / gate
def record(spark, tables: lake.LakeTables, run_id: str, layer: str, results: Iterable[CheckResult]) -> dict[str, Any]:
    lake.create_quality(spark, tables)
    results = list(results)
    checked_at = lake.utc_now()
    check_run_id = f"{layer}-{run_id}-{lake.new_run_id()}"
    rows = [(run_id, layer, r.check, r.status, r.observed, r.threshold, checked_at, check_run_id) for r in results]
    schema = ("run_id string, layer string, `check` string, status string, observed string, threshold string, "
              "checked_at timestamp, check_run_id string")
    if rows:
        spark.createDataFrame(rows, schema).writeTo(tables.checks).append()
    passed = bool(results) and all(r.status == "PASS" for r in results)
    for r in results:
        print(f"  [{r.status}] {layer}.{r.check}: observed {r.observed} (threshold {r.threshold})", flush=True)
    print(f"[quality] {layer} gate for run {run_id}: {'PASS' if passed else 'FAIL'} ({check_run_id})", flush=True)
    return {"layer": layer, "run_id": run_id, "check_run_id": check_run_id, "checked_at": checked_at.isoformat(),
            "passed": passed, "results": [r.__dict__ for r in results]}


def gate_status(spark, tables: lake.LakeTables, run_id: str, layer: str) -> dict[str, Any]:
    """Status of the most recent check run for (run_id, layer)."""
    if not lake.table_exists(spark, tables.checks):
        return {"passed": False, "reason": f"{tables.checks} does not exist"}
    from pyspark.sql import functions as F

    rows = (spark.table(tables.checks).where((F.col("run_id") == run_id) & (F.col("layer") == layer))
            .select("check_run_id", "checked_at", "check", "status").collect())
    if not rows:
        return {"passed": False, "reason": f"no {layer} checks recorded for run {run_id}"}
    latest = max(rows, key=lambda r: (r["checked_at"], r["check_run_id"]))["check_run_id"]
    mine = [r for r in rows if r["check_run_id"] == latest]
    failed = sorted(r["check"] for r in mine if r["status"] != "PASS")
    return {"passed": not failed, "check_run_id": latest, "checks": len(mine), "failed": failed,
            "reason": f"failed checks {failed}" if failed else "all checks PASS"}


def require_gate(spark, tables: lake.LakeTables, run_id: str, layer: str) -> dict[str, Any]:
    status = gate_status(spark, tables, run_id, layer)
    if not status["passed"]:
        raise GateNotPassed(f"quality gate '{layer}' for run {run_id} did not pass: {status['reason']}")
    return status


# ------------------------------------------------------------------ Bronze checks (P11-T2)
def bronze_check_results(spark, tables: lake.LakeTables, profile: Mapping[str, Any]) -> list[CheckResult]:
    """Bronze is append-only raw data: every landed file must match the P2 profile row count; lineage columns are never null."""
    from pyspark.sql import functions as F

    from adaptive_recommender.common.lake_rules import MONTH_FILES

    if not lake.table_exists(spark, tables.bronze):
        return [_check("table_exists[bronze]", "missing", False, "exists")]
    df = spark.table(tables.bronze)
    per_file = {r["_source_file"]: int(r["n"]) for r in df.groupBy("_source_file").agg(F.count(F.lit(1)).alias("n")).collect()}
    results = [_check("rows_present", sum(per_file.values()), sum(per_file.values()) > 0, "> 0")]
    for month, src in MONTH_FILES.items():
        if src in per_file:
            expected = int(profile["months"][month]["rows"])
            results.append(_check(f"row_count_matches_profile[{src}]", per_file[src], per_file[src] == expected, f"== {expected} (P2 profile)"))
    unknown = sorted(set(per_file) - set(MONTH_FILES.values()))
    results.append(_check("known_source_files", unknown or "all known", not unknown, "only the REES46 month files"))
    nulls = df.agg(F.sum(F.when(F.col("_job_id").isNull() | F.col("_ingested_at").isNull() | F.col("_source_file").isNull(), 1).otherwise(0)).alias("n")).collect()[0]["n"]
    results.append(zero("lineage_columns_not_null", int(nulls or 0)))
    return results


def run_bronze_checks(spark, tables: lake.LakeTables, run_id: str, profile: Mapping[str, Any]) -> dict[str, Any]:
    return record(spark, tables, run_id, "bronze", bronze_check_results(spark, tables, profile))


def current_silver_run(spark, tables: lake.LakeTables, month: str) -> str:
    """The Silver run that holds ``month`` (``--run-id current``); refuses when there is not exactly one."""
    from pyspark.sql import functions as F

    from adaptive_recommender.common.lake_rules import MONTH_FILES

    runs = sorted(r[0] for r in spark.table(tables.silver).where(F.col("_source_file") == MONTH_FILES[month])
                  .select("_silver_run_id").distinct().collect())
    if len(runs) != 1:
        raise GateNotPassed(f"month {month} is held by {len(runs)} Silver runs {runs}; give an explicit --run-id")
    return runs[0]


# ------------------------------------------------------------------ Silver checks
def silver_check_results(spark, tables: lake.LakeTables, run_id: str,
                         bronze_rows: Mapping[str, int] | None = None) -> list[CheckResult]:
    from pyspark.sql import functions as F

    df = spark.table(tables.silver).where(F.col("_silver_run_id") == run_id)
    a = df.agg(
        F.count(F.lit(1)).alias("rows"),
        *[F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(f"null_{c}")
          for c in ("event_id", "event_time", "product_id", "user_id")],
        F.sum(F.when(F.col("event_type").isNull() | ~F.col("event_type").isin(*CONTRACT_EVENT_TYPES), 1)
              .otherwise(0)).alias("bad_event_type"),
        F.sum(F.when(F.col("price") < 0, 1).otherwise(0)).alias("negative_price"),
        F.sum(F.when(~F.col("sample_bucket").between(0, 99), 1).otherwise(0)).alias("bad_bucket"),
    ).collect()[0].asDict()
    a = {k: int(v or 0) for k, v in a.items()}
    dup = (df.groupBy("event_id").agg(F.count(F.lit(1)).alias("n")).where(F.col("n") > 1)
           .agg(F.count(F.lit(1)).alias("ids"), F.sum(F.col("n") - 1).alias("surplus")).collect()[0])
    results = [zero(f"not_null_{c}", a[f"null_{c}"]) for c in ("event_id", "event_time", "product_id", "user_id")]
    results += [
        _check("unique_event_id", f"{int(dup['ids'] or 0)} duplicated ids ({int(dup['surplus'] or 0)} surplus rows)",
               int(dup["ids"] or 0) == 0, "0 duplicated ids"),
        _check("accepted_values_event_type", a["bad_event_type"], a["bad_event_type"] == 0,
               f"0 rows outside {list(CONTRACT_EVENT_TYPES)}"),
        _check("price_non_negative", a["negative_price"], a["negative_price"] == 0, "0 rows with price < 0"),
        zero("sample_bucket_in_0_99", a["bad_bucket"]),
        _check("rows_present", a["rows"], a["rows"] > 0, "> 0"),
    ]
    inv = spark.table(tables.invalid).where(F.col("_silver_run_id") == run_id)
    sources = sorted({r[0] for r in df.select("_source_file").distinct().collect()}
                     | {r[0] for r in inv.select("_source_file").distinct().collect()})
    for src in sources:
        b = (bronze_rows or {}).get(src)
        if b is None:
            b = spark.table(tables.bronze).where(F.col("_source_file") == src).count()
        s = df.where(F.col("_source_file") == src).count()
        i = inv.where(F.col("_source_file") == src).count()
        results.append(_check(f"row_count_reconciliation[{src}]", f"bronze={b} silver={s} invalid={i}",
                              b == s + i, "bronze == silver + invalid"))
    return results


def run_silver_checks(spark, tables: lake.LakeTables, run_id: str, bronze_rows: Mapping[str, int] | None = None,
                      extra: Iterable[CheckResult] = ()) -> dict[str, Any]:
    return record(spark, tables, run_id, "silver", [*silver_check_results(spark, tables, run_id, bronze_rows), *extra])


# ------------------------------------------------------------------ Gold checks
def gold_check_results(spark, tables: lake.LakeTables, run_id: str) -> list[CheckResult]:
    from pyspark.sql import functions as F

    results: list[CheckResult] = []
    stamps: set = set()
    frames = {}
    for t in GOLD_TABLES:
        name = tables.gold(t)
        if not lake.table_exists(spark, name):
            results.append(_check(f"table_exists[{t}]", "missing", False, "exists"))
            continue
        df = spark.table(name).where(F.col("run_id") == run_id)
        frames[t] = df
        st = df.agg(F.count(F.lit(1)).alias("n"), F.collect_set("updated_at").alias("u")).collect()[0]
        stamps |= set(st["u"] or [])
        results.append(_check(f"row_count_positive[{t}]", int(st["n"]), int(st["n"]) > 0, "> 0"))
    results.append(_check("freshness_single_updated_at", sorted(str(s) for s in stamps), len(stamps) == 1,
                          "every Gold row of this run carries the run's single updated_at"))
    if "product_stats" in frames:
        ps = frames["product_stats"].agg(
            F.min("popularity_score").alias("lo"), F.max("popularity_score").alias("hi"),
            F.sum(F.when(F.col("popularity_score").isNull(), 1).otherwise(0)).alias("nulls"),
            (F.count(F.lit(1)) - F.countDistinct("product_id")).alias("dup")).collect()[0]
        results.append(_check("popularity_in_0_1[product_stats]", f"min={ps['lo']} max={ps['hi']} nulls={ps['nulls']}",
                              ps["lo"] is not None and ps["lo"] >= 0 and ps["hi"] <= 1 and ps["nulls"] == 0, "[0, 1]"))
        results.append(zero("unique_product_id[product_stats]", int(ps["dup"])))
    if "category_popularity" in frames:
        cp = frames["category_popularity"].agg(F.min("popularity_score").alias("lo"),
                                               F.max("popularity_score").alias("hi"),
                                               F.max("rank").alias("max_rank")).collect()[0]
        results.append(_check("popularity_in_0_1[category_popularity]", f"min={cp['lo']} max={cp['hi']}",
                              cp["lo"] is not None and cp["lo"] >= 0 and cp["hi"] <= 1, "[0, 1]"))
        results.append(_check("rank_le_100[category_popularity]", cp["max_rank"],
                              cp["max_rank"] is not None and cp["max_rank"] <= 100, "<= 100"))
    for t in ("user_profiles", "implicit_feedback"):
        if t in frames:
            r = frames[t].agg(F.date_format(F.max("last_event_time"), "yyyy-MM-dd HH:mm:ss").alias("mx"),
                              (F.max("last_event_time") < F.lit(OCTOBER_END).cast("timestamp")).alias("ok")).collect()[0]
            results.append(_check(f"october_only[{t}]", r["mx"], bool(r["ok"]), f"max(last_event_time) < {OCTOBER_END}"))
    if "implicit_feedback" in frames:
        f = frames["implicit_feedback"].agg(F.sum(F.when(F.col("rating") <= 0, 1).otherwise(0)).alias("bad"),
                                            (F.count(F.lit(1)) - F.countDistinct("user_id", "product_id")).alias("dup")
                                            ).collect()[0]
        results.append(zero("rating_positive[implicit_feedback]", int(f["bad"] or 0)))
        results.append(zero("unique_user_product[implicit_feedback]", int(f["dup"] or 0)))
    if "user_profiles" in frames and "user_category_long" in frames:
        # P3A-C1: computed here from the run's Gold tables, so in-job and standalone gates record the same checks.
        cat_cols = [c for c in frames["user_profiles"].columns if re.fullmatch(r"cat\d\d_events", c)]
        wide = frames["user_profiles"].agg(*[F.sum(F.col(c)).alias(c) for c in cat_cols]).collect()[0].asDict()
        wide_sum = sum(int(v or 0) for v in wide.values())
        long_sum = int(frames["user_category_long"].agg(F.sum("events")).collect()[0][0] or 0)
        results.append(_check("pivot_unpivot_consistent",
                              json.dumps({"wide_cell_sum": wide_sum, "long_events_sum": long_sum,
                                          "equal": wide_sum == long_sum}),
                              bool(cat_cols) and wide_sum == long_sum, "wide sum == long sum"))
    if "user_profiles" in frames:
        mx = frames["user_profiles"].agg(F.date_format(F.max("last_event_time"), "yyyy-MM-dd HH:mm:ss").alias("mx"),
                                         (F.max("last_event_time") < F.lit(OCTOBER_END).cast("timestamp")).alias("ok")
                                         ).collect()[0]
        results.append(_check("october_only_input", mx["mx"], bool(mx["ok"]),
                              f"max(event_time) of the run's input (= max last_event_time) < {OCTOBER_END}"))
    if "user_brand_affinity" in frames:
        b = frames["user_brand_affinity"].agg(F.min("share").alias("lo"), F.max("share").alias("hi"),
                                              F.max("brand_rank").alias("r")).collect()[0]
        results.append(_check("share_in_0_1[user_brand_affinity]", f"min={b['lo']} max={b['hi']} max_rank={b['r']}",
                              b["lo"] is not None and b["lo"] > 0 and b["hi"] <= 1 and b["r"] <= 5,
                              "(0, 1], top-5 per user"))
    return results


def run_gold_checks(spark, tables: lake.LakeTables, run_id: str, extra: Iterable[CheckResult] = ()) -> dict[str, Any]:
    """`extra` is for ad-hoc additions only: every standard Gold check is computed from the Gold tables (P3A-C1)."""
    return record(spark, tables, run_id, "gold", [*gold_check_results(spark, tables, run_id), *extra])


# ------------------------------------------------------------------ ALS candidate checks (P3-T7)
ALS_TOP_N = 50


def als_check_results(spark, tables: lake.LakeTables, run_id: str, model_root: str) -> list[CheckResult]:
    """Checks on ``gold.als_candidates`` of an ALS run; the Gold run it was built from is stored in the rows."""
    from pyspark.sql import functions as F

    name = tables.gold("als_candidates")
    if not lake.table_exists(spark, name):
        return [_check("table_exists[als_candidates]", "missing", False, "exists")]
    c = spark.table(name).where(F.col("run_id") == run_id)
    a = c.agg(F.count(F.lit(1)).alias("rows"), F.countDistinct("user_id").alias("users"),
              F.collect_set("gold_run_id").alias("gold_runs"), F.collect_set("model_run_id").alias("model_runs"),
              F.collect_set("updated_at").alias("stamps"), F.min("rank").alias("rmin"), F.max("rank").alias("rmax"),
              F.sum(F.when(F.col("als_score").isNull(), 1).otherwise(0)).alias("null_scores"),
              (F.count(F.lit(1)) - F.countDistinct("user_id", "rank")).alias("dup_rank"),
              (F.count(F.lit(1)) - F.countDistinct("user_id", "product_id")).alias("dup_product")).collect()[0]
    gold_runs = sorted(a["gold_runs"] or [])
    results = [
        _check("candidates_non_empty", f"rows={a['rows']} users={a['users']}", int(a["rows"]) > 0, "> 0 rows"),
        _check("single_gold_run", gold_runs, len(gold_runs) == 1, "exactly one source Gold run"),
        _check("model_run_id_matches", sorted(a["model_runs"] or []), sorted(a["model_runs"] or []) == [run_id],
               f"== ['{run_id}']"),
        _check("rank_in_1_50", f"min={a['rmin']} max={a['rmax']}",
               a["rmin"] is not None and a["rmin"] >= 1 and a["rmax"] <= ALS_TOP_N, f"[1, {ALS_TOP_N}]"),
        zero("als_score_not_null", int(a["null_scores"] or 0)),
        zero("unique_user_rank", int(a["dup_rank"] or 0)),
        zero("unique_user_product", int(a["dup_product"] or 0)),
        _check("freshness_single_updated_at", sorted(str(s) for s in (a["stamps"] or [])), len(a["stamps"] or []) == 1,
               "one updated_at per run"),
    ]
    if len(gold_runs) == 1:
        g = gold_runs[0]
        gate = gate_status(spark, tables, g, "gold")
        results.append(_check("source_gold_gate_passed", f"{g}: {gate['reason']}", gate["passed"], "Gold gate PASS"))
        ps = spark.table(tables.gold("product_stats")).where(F.col("run_id") == g).select("product_id")
        missing = c.select("product_id").distinct().join(ps, "product_id", "left_anti").count()
        results.append(zero("candidate_product_in_product_stats", missing))
        up = (spark.table(tables.gold("user_profiles")).where((F.col("run_id") == g) & (F.col("total_events") >= 3))
              .select("user_id"))
        outside = c.select("user_id").distinct().join(up, "user_id", "left_anti").count()
        results.append(zero("candidate_users_have_3_interactions", outside))
    try:
        from pyspark.ml.recommendation import ALSModel

        model = ALSModel.load(f"{model_root.rstrip('/')}/als/{run_id}/model")
        results.append(_check("model_reloads", f"rank={model.rank}", int(model.rank) > 0, "ALSModel.load succeeds"))
    except Exception as exc:  # noqa: BLE001 - any load failure is a gate failure
        results.append(_check("model_reloads", f"{type(exc).__name__}: {str(exc)[:160]}", False, "ALSModel.load succeeds"))
    return results


def run_als_checks(spark, tables: lake.LakeTables, run_id: str, model_root: str) -> dict[str, Any]:
    return record(spark, tables, run_id, "als", als_check_results(spark, tables, run_id, model_root))


# ------------------------------------------------------------------ CLI
def run_gate(spark, tables: lake.LakeTables, layer: str, run_id: str, model_root: str = "", month: str = "10") -> int:
    if layer == "silver" and run_id == "current":
        run_id = current_silver_run(spark, tables, month)
        print(f"[quality] silver run 'current' for month {month} = {run_id}", flush=True)
    if layer == "bronze":
        res = run_bronze_checks(spark, tables, run_id, lake.load_profile(lake.DEFAULT_PROFILE))
    elif layer == "als":
        res = run_als_checks(spark, tables, run_id, model_root)
    elif layer == "silver":
        res = run_silver_checks(spark, tables, run_id)
    elif layer == "gold":
        res = run_gold_checks(spark, tables, run_id)
    else:
        raise ValueError(f"unknown layer {layer!r}")
    return 0 if res["passed"] else 1


def main(argv: list[str] | None = None) -> int:
    from adaptive_recommender.common.config import Settings

    settings = Settings.from_env()
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--layer", choices=("bronze", "silver", "gold", "als"), required=True)
    p.add_argument("--run-id", required=True, help="a run id; for silver also `current` (the run that holds --month)")
    p.add_argument("--month", choices=("10", "11"), default="10", help="silver with --run-id current")
    args = p.parse_args(argv)
    spark = lake.build_lake_spark(f"quality-{args.layer}-{args.run_id}", settings)
    try:
        code = run_gate(spark, lake.LakeTables(settings.lake_catalog), args.layer, args.run_id,
                        settings.model_root, args.month)
    finally:
        spark.stop()
    if code:
        print(f"[quality] FAIL - downstream jobs will refuse run {args.run_id}", file=sys.stderr)
    return code


if __name__ == "__main__":
    raise SystemExit(main())
