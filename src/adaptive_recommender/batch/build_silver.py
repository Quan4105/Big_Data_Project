"""P3-T2 Silver: typed, validated REES46 events in ``lake.silver.events`` (one month per run).

From ``lake.bronze.rees46_events WHERE _source_file = <month file>``:

* typed columns (``event_time`` timestamp UTC, ``product_id``/``category_id`` bigint,
  ``price`` double, ``user_id`` string as read), ``category_key`` (D-05),
  ``sample_bucket`` (D-12, hashes the user_id STRING - shared ``lake_rules`` expression),
  ``event_date``, ``event_hour``, ``month``;
* ``dup_ordinal`` = row_number over the D-07 natural key, ``event_id`` = sha256 of the
  natural key + dup_ordinal (D-24: null ``user_session`` hashed as ''), and
  ``exact_duplicate`` = the row equals the previous one in all 9 source columns;
* invalid rows (reason codes ``lake_rules.INVALID_REASONS``) go to
  ``lake.quality.invalid_events``; nothing is dropped silently.

Re-running a month replaces that month (Iceberg overwrite by the month's event_time range,
partition aligned on ``days(event_time)``) and that file's invalid rows, so re-runs never
double rows. The job asserts ``bronze_rows = silver_rows + invalid_rows`` and Silver S10 +
invalid S10 = the profile's S10 events, writes the manifest, then runs the fail-closed
Silver quality gate (``batch/quality.py``). Exit 0 only if everything passes.

    python -m adaptive_recommender.batch.build_silver --month 10 --run-id <id>
"""

from __future__ import annotations

import argparse
from typing import Any

from adaptive_recommender.batch import lake, quality
from adaptive_recommender.common.lake_rules import (
    BUCKET_EXPR, CATEGORY_KEY_EXPR, COLUMNS, CONTRACT_EVENT_TYPES, EVENT_ID_EXPR, MONTH_FILES, NATURAL_KEY,
    SAMPLES, SILVER_BUCKET_EXPR, TS_FORMAT, month_bounds)

ORDER_COLUMNS = ("category_id", "category_code", "brand", "price", "event_time", "product_id")  # raw strings


def classify(bronze_df):
    """Add typed columns and ``reason`` (null = valid) / ``reasons`` to Bronze rows."""
    from pyspark.sql import functions as F

    raw = bronze_df.select(*[F.col(c).alias(f"r_{c}") for c in COLUMNS], "_source_file")
    ts = F.to_timestamp(F.col("r_event_time"), TS_FORMAT)
    pid = F.col("r_product_id").cast("bigint")
    price = F.col("r_price").cast("double")
    uid = F.col("r_user_id")
    rules = [
        ("unparseable_event_time", ts.isNull()),
        ("invalid_event_type", F.col("r_event_type").isNull() | ~F.col("r_event_type").isin(*CONTRACT_EVENT_TYPES)),
        ("invalid_product_id", pid.isNull() | (pid <= 0)),
        ("negative_price", price.isNotNull() & (price < 0)),
        ("missing_user_id", uid.isNull() | (F.trim(uid) == "")),
    ]
    reason = F.lit(None).cast("string")
    for name, cond in reversed(rules):
        reason = F.when(cond, F.lit(name)).otherwise(reason)
    reasons = F.array_compact(F.array(*[F.when(cond, F.lit(name)) for name, cond in rules]))
    return raw.select(
        "*",
        ts.alias("event_time"), F.col("r_event_type").alias("event_type"), pid.alias("product_id"),
        F.col("r_category_id").cast("bigint").alias("category_id"), F.col("r_category_code").alias("category_code"),
        F.col("r_brand").alias("brand"), price.alias("price"), uid.alias("user_id"),
        F.col("r_user_session").alias("user_session"), reason.alias("reason"), reasons.alias("reasons"))


def silver_rows(classified, run_id: str):
    """Valid rows -> Silver schema (``lake.SILVER_COLUMNS`` order)."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    valid = classified.where(F.col("reason").isNull())
    w = Window.partitionBy(*NATURAL_KEY).orderBy(*[F.col(f"r_{c}").asc_nulls_first() for c in ORDER_COLUMNS])
    same_as_prev = None
    for c in COLUMNS:
        eq = F.lag(F.col(f"r_{c}")).over(w).eqNullSafe(F.col(f"r_{c}"))
        same_as_prev = eq if same_as_prev is None else same_as_prev & eq
    out = (valid.withColumn("dup_ordinal", F.row_number().over(w))
           .withColumn("exact_duplicate", (F.col("dup_ordinal") > 1) & same_as_prev))
    return out.select(
        F.expr(EVENT_ID_EXPR).alias("event_id"), "event_time", "event_type", "product_id", "category_id",
        "category_code", F.expr(CATEGORY_KEY_EXPR).alias("category_key"), "brand", "price", "user_id",
        "user_session", F.col("dup_ordinal").cast("int").alias("dup_ordinal"), "exact_duplicate",
        F.expr(SILVER_BUCKET_EXPR).cast("int").alias("sample_bucket"), F.to_date("event_time").alias("event_date"),
        F.hour("event_time").alias("event_hour"), F.month("event_time").alias("month"), "_source_file",
        F.lit(run_id).alias("_silver_run_id"))


def invalid_rows(classified, run_id: str, detected_at):
    from pyspark.sql import functions as F

    bad = classified.where(F.col("reason").isNotNull())
    bucket = F.when(F.col("r_user_id").isNull(), F.lit(-1)).otherwise(F.expr(BUCKET_EXPR.replace("user_id", "r_user_id")))
    return bad.select(*[F.col(f"r_{c}").alias(c) for c in COLUMNS], "reason", "reasons",
                      bucket.cast("int").alias("sample_bucket"), "_source_file", F.lit(run_id).alias("_silver_run_id"),
                      F.lit(detected_at).cast("timestamp").alias("detected_at"))


def _bucket_sum(col: str, sample: str):
    from pyspark.sql import functions as F

    lo, hi = SAMPLES[sample]
    return F.sum(F.when(F.col(col).between(lo, hi), 1).otherwise(0))


def build_month(spark, tables: lake.LakeTables, month: str, run_id: str) -> dict[str, Any]:
    """Write one month to Silver + invalid_events; return counts (no assertions)."""
    from pyspark.sql import functions as F

    lake.create_silver(spark, tables)
    lake.create_quality(spark, tables)
    src = MONTH_FILES[month]
    start, end = month_bounds(month)
    bronze = spark.table(tables.bronze).where(F.col("_source_file") == src)
    bronze_count = bronze.count()
    classified = classify(bronze)
    detected_at = lake.utc_now()
    invalid_rows(classified, run_id, detected_at).writeTo(tables.invalid).overwrite(F.col("_source_file") == src)
    in_month = (F.col("event_time") >= F.lit(start).cast("timestamp")) & (F.col("event_time") < F.lit(end).cast("timestamp"))
    silver_rows(classified, run_id).writeTo(tables.silver).overwrite(in_month)

    s = (spark.table(tables.silver).where(F.col("_silver_run_id") == run_id)
         .agg(F.count(F.lit(1)).alias("rows"),
              F.sum(F.when(~in_month, 1).otherwise(0)).alias("outside_month"),
              F.sum(F.when(F.col("dup_ordinal") > 1, 1).otherwise(0)).alias("natural_key_dup_surplus"),
              F.sum(F.when(F.col("exact_duplicate"), 1).otherwise(0)).alias("exact_dup_surplus"),
              F.sum(F.when(F.col("price").isNull(), 1).otherwise(0)).alias("price_null"),
              F.sum(F.when(F.col("user_session").isNull(), 1).otherwise(0)).alias("user_session_null"),
              F.sum(F.when(F.col("category_code").isNull(), 1).otherwise(0)).alias("category_code_null"),
              _bucket_sum("sample_bucket", "S1").alias("S1"), _bucket_sum("sample_bucket", "S10").alias("S10"))
         .collect()[0].asDict())
    inv = spark.table(tables.invalid).where(F.col("_silver_run_id") == run_id)
    by_reason = {r["reason"]: r["n"] for r in inv.groupBy("reason").agg(F.count(F.lit(1)).alias("n")).collect()}
    inv_s = inv.agg(F.count(F.lit(1)).alias("rows"), _bucket_sum("sample_bucket", "S1").alias("S1"),
                    _bucket_sum("sample_bucket", "S10").alias("S10")).collect()[0].asDict()
    as_int = lambda d: {k: int(v or 0) for k, v in d.items()}  # noqa: E731
    return {"month": month, "source_file": src, "bronze_rows": bronze_count, "silver": as_int(s),
            "invalid": as_int(inv_s), "invalid_by_reason": by_reason, "month_range": [start, end]}


def pruning_evidence(spark, tables: lake.LakeTables, month: str) -> dict[str, Any]:
    """Data files of the month vs files a ``sample_bucket = 0`` scan must read.

    (a) from the Iceberg ``files`` metadata table (per-file lower/upper bounds of
    ``sample_bucket``); (b) from Iceberg's scan metrics of two real scans (AQE and count
    push-down disabled for these two queries only so the scan node keeps its metrics).
    """
    start, end = month_bounds(month)
    d0, d1 = start[:10], end[:10]
    f = spark.sql(
        f"SELECT count(*) AS files, sum(record_count) AS records, sum(file_size_in_bytes) AS bytes, "
        f"sum(CASE WHEN readable_metrics.sample_bucket.lower_bound <= 0 AND readable_metrics.sample_bucket.upper_bound >= 0 "
        f"THEN 1 ELSE 0 END) AS files_bucket0, "
        f"sum(CASE WHEN readable_metrics.sample_bucket.lower_bound <= 9 THEN 1 ELSE 0 END) AS files_s10 "
        f"FROM {tables.silver}.files WHERE partition.event_time_day >= DATE'{d0}' AND partition.event_time_day < DATE'{d1}'"
    ).collect()[0].asDict()
    where = f"event_time >= TIMESTAMP'{start}' AND event_time < TIMESTAMP'{end}'"
    scans = {}
    for name, pred in (("full", "sample_bucket >= 0"), ("bucket0", "sample_bucket = 0")):
        scans[name] = _scan_metrics(spark, f"SELECT count(*) AS n FROM {tables.silver} WHERE {where} AND {pred}")
    return {"files_metadata": {k: int(v or 0) for k, v in f.items()}, "scans": scans}


def _scan_metrics(spark, sql: str) -> dict[str, Any]:
    saved = {k: spark.conf.get(k, None) for k in ("spark.sql.adaptive.enabled", "spark.sql.iceberg.aggregate-push-down.enabled")}
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    spark.conf.set("spark.sql.iceberg.aggregate-push-down.enabled", "false")
    try:
        df = spark.sql(sql)
        rows = df.collect()[0][0]
        out: dict[str, Any] = {"sql": sql, "rows": int(rows)}
        try:
            plan = df._jdf.queryExecution().executedPlan()
            leaves = plan.collectLeaves()
            for i in range(leaves.size()):
                metrics = leaves.apply(i).metrics()
                for key in ("resultDataFiles", "skippedDataFiles", "totalDataFileSize", "totalFileSize",
                            "scannedDataManifests", "numOutputRows"):
                    opt = metrics.get(key)
                    if opt.isDefined():
                        out[key] = int(opt.get().value())
        except Exception as exc:  # metrics are best effort; files metadata above is authoritative
            out["metrics_error"] = str(exc)[:200]
        return out
    finally:
        for k, v in saved.items():
            if v is None:
                spark.conf.unset(k)
            else:
                spark.conf.set(k, v)


def reconcile(info: dict[str, Any], profile_month: dict[str, Any] | None) -> dict[str, Any]:
    """Pure: the P3-T2 assertions for one month."""
    s, inv = info["silver"], info["invalid"]
    out = {
        "bronze_rows": info["bronze_rows"], "silver_rows": s["rows"], "invalid_rows": inv["rows"],
        "bronze_eq_silver_plus_invalid": info["bronze_rows"] == s["rows"] + inv["rows"],
        "rows_outside_month": s["outside_month"], "no_rows_outside_month": s["outside_month"] == 0,
    }
    if profile_month is not None:
        prof = profile_month["samples_d12"]
        for name in ("S1", "S10"):
            out[f"{name}_silver_plus_invalid"] = s[name] + inv[name]
            out[f"{name}_profile"] = prof[name]["events"]
            out[f"{name}_matches_profile"] = s[name] + inv[name] == prof[name]["events"]
        out["profile_rows"] = profile_month["rows"]
        out["bronze_eq_profile_rows"] = info["bronze_rows"] == profile_month["rows"]
        out["exact_dup_surplus_silver"] = s["exact_dup_surplus"]
        out["exact_dup_surplus_profile_fingerprint"] = profile_month["duplicates"]["duplicate_surplus_rows"]
        out["natural_key_dup_surplus_silver"] = s["natural_key_dup_surplus"]
    keys = [k for k in out if k.endswith(("_matches_profile", "bronze_eq_silver_plus_invalid", "no_rows_outside_month",
                                          "bronze_eq_profile_rows"))]
    out["ok"] = all(out[k] for k in keys)
    return out


def silver_is_current(*, bronze_rows: int, silver_rows: int, invalid_rows: int, run_ids: list, gate_passed: bool) -> bool:
    """Pure rule of ``--skip-if-current``: one Silver run holds the month, it reconciles with Bronze and its gate passed."""
    return bronze_rows > 0 and len(run_ids) == 1 and silver_rows + invalid_rows == bronze_rows and bool(gate_passed)


def silver_state(spark, tables: lake.LakeTables, month: str) -> dict[str, Any]:
    from pyspark.sql import functions as F

    src = MONTH_FILES[month]
    bronze = spark.table(tables.bronze).where(F.col("_source_file") == src).count() if lake.table_exists(spark, tables.bronze) else 0
    if not lake.table_exists(spark, tables.silver):
        return {"bronze_rows": bronze, "silver_rows": 0, "invalid_rows": 0, "run_ids": [], "gate_passed": False}
    silver = spark.table(tables.silver).where(F.col("_source_file") == src)
    runs = sorted(r[0] for r in silver.select("_silver_run_id").distinct().collect())
    invalid = (spark.table(tables.invalid).where(F.col("_source_file") == src).count() if lake.table_exists(spark, tables.invalid) else 0)
    gate = quality.gate_status(spark, tables, runs[0], "silver")["passed"] if len(runs) == 1 else False
    return {"bronze_rows": bronze, "silver_rows": silver.count(), "invalid_rows": invalid, "run_ids": runs, "gate_passed": gate}


def main(argv: list[str] | None = None) -> int:
    from adaptive_recommender.common.config import Settings

    settings = Settings.from_env()
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--month", choices=("10", "11"), required=True)
    p.add_argument("--run-id", default=None)
    p.add_argument("--profile-json", default=str(lake.DEFAULT_PROFILE))
    p.add_argument("--skip-pruning", action="store_true", help="do not run the two pruning measurement scans")
    p.add_argument("--skip-if-current", action="store_true",
                   help="orchestration (P11-T2): leave the month alone when exactly one Silver run holds it, silver + invalid == bronze "
                        "rows and that run's quality gate passed; exit 0")
    args = p.parse_args(argv)

    run_id = args.run_id or lake.new_run_id()
    profile = lake.load_profile(args.profile_json)
    tables = lake.LakeTables(settings.lake_catalog)
    spark = lake.build_lake_spark(f"silver-{args.month}-{run_id}", settings)
    clock = lake.Stopwatch()
    try:
        if args.skip_if_current:
            state = silver_state(spark, tables, args.month)
            if silver_is_current(**state):
                print(f"[silver] month {args.month}: current (run {state['run_ids'][0]}: silver {state['silver_rows']:,} + invalid "
                      f"{state['invalid_rows']:,} = bronze {state['bronze_rows']:,}, gate passed) - skipped (--skip-if-current); SILVER UP TO DATE", flush=True)
                return 0
            print(f"[silver] month {args.month}: not current ({state}) - rebuilding", flush=True)
        info = build_month(spark, tables, args.month, run_id)
        clock.lap("build + counts")
        rec = reconcile(info, profile["months"][args.month])
        print(f"[silver] month {args.month}: bronze={rec['bronze_rows']:,} silver={rec['silver_rows']:,} "
              f"invalid={rec['invalid_rows']:,} S10={rec['S10_silver_plus_invalid']:,} (profile {rec['S10_profile']:,}) "
              f"exact-dup surplus={rec['exact_dup_surplus_silver']:,} (profile {rec['exact_dup_surplus_profile_fingerprint']:,}) "
              f"natural-key dup surplus={rec['natural_key_dup_surplus_silver']:,} -> {'OK' if rec['ok'] else 'MISMATCH'}",
              flush=True)
        pruning = None if args.skip_pruning else pruning_evidence(spark, tables, args.month)
        if pruning:
            clock.lap("pruning evidence")
        extra = [quality.CheckResult("s10_matches_profile", "PASS" if rec["S10_matches_profile"] else "FAIL",
                                     str(rec["S10_silver_plus_invalid"]), f"== {rec['S10_profile']} (profile JSON)"),
                 quality.CheckResult("rows_within_month", "PASS" if rec["no_rows_outside_month"] else "FAIL",
                                     str(rec["rows_outside_month"]), "== 0")]
        gate = quality.run_silver_checks(spark, tables, run_id, bronze_rows={info["source_file"]: info["bronze_rows"]},
                                         extra=extra)
        clock.lap("quality gate")
        ok = rec["ok"] and gate["passed"]
        manifest = {
            "job": "silver", "task": "P3-T2", "run_id": run_id, "month": args.month, "table": tables.silver,
            "invalid_table": tables.invalid, "profile_json": args.profile_json, "counts": info, "reconciliation": rec,
            "duplicate_definitions": {
                "exact_dup_surplus_silver": "valid rows equal to the previous row in all 9 raw source columns "
                                            "within the D-07 natural-key window (exact string comparison)",
                "exact_dup_surplus_profile_fingerprint": "P2 profile: rows beyond the first copy of each 96-bit "
                                                         "fingerprint of all 9 columns (all rows incl. invalid)",
                "natural_key_dup_surplus_silver": "rows with dup_ordinal > 1, i.e. same (user_id, user_session, "
                                                  "event_time, event_type, product_id) - D-07 natural key",
            },
            "pruning": pruning, "quality_gate": gate, "snapshots_after": lake.snapshots(spark, tables.silver)[-3:],
            "spark_conf": {k: v for k, v in spark.sparkContext.getConf().getAll()
                           if k in ("spark.master", "spark.driver.memory", "spark.sql.shuffle.partitions",
                                    "spark.sql.adaptive.enabled")},
            "runtime_seconds": clock.marks, "runtime_seconds_total": clock.total, "ok": ok,
        }
        path = lake.write_manifest(f"silver-{args.month}-{run_id}", manifest)
        print(f"[silver] manifest: {path} ; gate {'PASS' if gate['passed'] else 'FAIL'} ; "
              f"{'SILVER OK' if ok else 'SILVER FAILED'}")
        return 0 if ok else 1
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
