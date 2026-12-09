"""REES46 raw-data profile (Plan 2 P2-T3). Runs in spark-runner: `python scripts/tasks.py profile`.

Reads the raw CSVs from HDFS (``<HDFS_URI>/raw/rees46/2019-{Oct,Nov}.csv``) with an
explicit all-string schema, parses ``event_time`` with ``yyyy-MM-dd HH:mm:ss z`` and
computes, per month, the metrics listed in Plan 2 P2-T3, plus October/November overlap
and the D-12 sample sizes (S1 = bucket 0, S10 = buckets 0-9 of
``pmod(xxhash64(user_id), 100)``, ``user_id`` hashed as the string read from the CSV,
which is the Silver type).

Memory/IO rule: nothing of the 110M input rows is cached. Each month's CSV is scanned
exactly twice: (1) one aggregate grouped by ``event_type`` (rows, time parsing, nulls,
price, id shapes); (2) one ``GROUPING SETS`` aggregate writing small per-key counts
(users, products, categories/brands, session x user, duplicate row fingerprints) as
Parquet under a work directory, re-read for quantiles, samples and the overlap. All
counts, distinct counts and quantiles are exact; duplicate rows are detected with a
96-bit row fingerprint (see ``DUPLICATE_METHOD``).

    python -m adaptive_recommender.batch.profile_dataset                 # both months + overlap
    python -m adaptive_recommender.batch.profile_dataset --month 10      # one month -> JSON
    python -m adaptive_recommender.batch.profile_dataset --merge a.json b.json

Output: ``evidence/dataset/profile-<run_id>.json`` (provenance, Spark conf, runtimes,
input paths, metrics) and a Markdown summary on stdout.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from adaptive_recommender.common.config import Settings
from adaptive_recommender.common.dataset_checks import overlap, ratio, sample_sizes
from adaptive_recommender.common.dataset_report import profile_summary_markdown
from adaptive_recommender.common.provenance import collect_provenance

# Shared with Silver (P3-T2) so the sample buckets cannot drift (REVIEW-P2-1 P2-C1).
from adaptive_recommender.common.lake_rules import BUCKET_EXPR, COLUMNS, MONTH_FILES, TS_FORMAT  # noqa: E402
from adaptive_recommender.common.lake_rules import CONTRACT_EVENT_TYPES as KNOWN_EVENT_TYPES  # noqa: E402

SAMPLES = {"S1": range(0, 1), "S10": range(0, 10)}
QUANTILES = (0.5, 0.9, 0.99)
EVIDENCE_DIR = Path("evidence/dataset")
# Spark settings specific to this job (recorded in the JSON with the full conf).
JOB_CONF = {
    # Unparseable timestamps must become NULL (counted), not raise SparkUpgradeException.
    "spark.sql.legacy.timeParserPolicy": "CORRECTED",
    "spark.sql.ansi.enabled": "false",
}


def _schema():
    from pyspark.sql.types import StringType, StructField, StructType

    return StructType([StructField(c, StringType(), True) for c in COLUMNS])


def read_csv(spark, path: str):
    return spark.read.csv(path, header=True, schema=_schema(), mode="PERMISSIVE")


class Timer:
    def __init__(self) -> None:
        self.groups: dict[str, float] = {}

    def run(self, name: str, fn: Callable[[], Any]) -> Any:
        start = time.monotonic()
        value = fn()
        self.groups[name] = round(time.monotonic() - start, 1)
        print(f"  [{name}] {self.groups[name]} s", flush=True)
        return value


def _int(v: Any) -> int:
    return int(v) if v is not None else 0


# ------------------------------------------------------------------ per-month groups
def _group_basic(spark, path: str) -> dict[str, Any]:
    """One scan grouped by event_type: rows, time parsing, nulls, price, id shapes."""
    from pyspark.sql import functions as F

    df = read_csv(spark, path)
    ts = F.to_timestamp(F.col("event_time"), TS_FORMAT)
    price = F.col("price").cast("double")
    num = "^[0-9]+$"
    aggs = [
        F.count(F.lit(1)).alias("rows"),
        F.sum(F.when(F.col("event_time").isNotNull() & ts.isNull(), 1).otherwise(0)).alias("parse_failures"),
        F.sum(F.when(F.col("event_time").isNotNull() & ~F.col("event_time").endswith(" UTC"), 1).otherwise(0))
        .alias("event_time_not_utc_suffix"),
        # formatted in the session time zone (UTC), independent of the Python process TZ
        F.date_format(F.min(ts), "yyyy-MM-dd'T'HH:mm:ss").alias("min_ts"),
        F.date_format(F.max(ts), "yyyy-MM-dd'T'HH:mm:ss").alias("max_ts"),
        F.sum(F.when(F.col("price").isNotNull() & price.isNull(), 1).otherwise(0)).alias("price_unparseable"),
        F.sum(F.when(price < 0, 1).otherwise(0)).alias("price_negative"),
        F.sum(F.when(price == 0, 1).otherwise(0)).alias("price_zero"),
        F.min(price).alias("price_min"),
        F.max(price).alias("price_max"),
    ]
    for c in ("user_id", "product_id", "category_id"):
        aggs.append(F.sum(F.when(F.col(c).isNotNull() & ~F.col(c).rlike(num), 1).otherwise(0)).alias(f"{c}_non_numeric"))
    aggs += [F.sum(F.when(F.col(c).isNull(), 1).otherwise(0)).alias(f"null_{c}") for c in COLUMNS]
    rows = [r.asDict() for r in df.groupBy("event_type").agg(*aggs).collect()]

    total = sum(_int(r["rows"]) for r in rows)
    summed = lambda key: sum(_int(r[key]) for r in rows)  # noqa: E731
    mins = [r["min_ts"] for r in rows if r["min_ts"] is not None]
    maxs = [r["max_ts"] for r in rows if r["max_ts"] is not None]
    pmins = [r["price_min"] for r in rows if r["price_min"] is not None]
    pmaxs = [r["price_max"] for r in rows if r["price_max"] is not None]
    by_type = {str(r["event_type"]): _int(r["rows"]) for r in rows}
    nulls = {c: {"count": summed(f"null_{c}"), "ratio": ratio(summed(f"null_{c}"), total)} for c in COLUMNS}
    return {
        "rows": total,
        "event_time": {
            "format": TS_FORMAT,
            "parse_failures": summed("parse_failures"),
            "not_utc_suffix": summed("event_time_not_utc_suffix"),
            "format_matches": summed("parse_failures") == 0 and nulls["event_time"]["count"] == 0,
            "min": min(mins) if mins else None,
            "max": max(maxs) if maxs else None,
            "timezone": "UTC",
        },
        "event_type_counts": dict(sorted(by_type.items(), key=lambda kv: -kv[1])),
        "event_type_ratios": {k: ratio(v, total) for k, v in sorted(by_type.items(), key=lambda kv: -kv[1])},
        "unknown_event_types": sorted(k for k in by_type if k not in KNOWN_EVENT_TYPES),
        "remove_from_cart_present": by_type.get("remove_from_cart", 0) > 0,
        "remove_from_cart_rows": by_type.get("remove_from_cart", 0),
        "nulls": nulls,
        "price": {
            "unparseable": summed("price_unparseable"),
            "negative": summed("price_negative"),
            "zero": summed("price_zero"),
            "zero_ratio": ratio(summed("price_zero"), total),
            "min": min(pmins) if pmins else None,
            "max": max(pmaxs) if pmaxs else None,
        },
        "id_shape": {f"{c}_non_numeric": summed(f"{c}_non_numeric") for c in ("user_id", "product_id", "category_id")},
    }


KEY_SETS = {
    # name -> grouping columns. One CSV scan computes all of them (GROUPING SETS).
    "user": ("user_id",),
    "product": ("product_id",),
    "category": ("category_id", "category_code", "brand"),
    "session_user": ("user_session", "user_id"),
    "row": ("h1", "h2"),
}
NULL_SENTINEL = "\\u0000"  # Spark SQL escape for NUL; keeps (a, NULL) and (NULL, a) apart in the row hash
DUPLICATE_METHOD = ("rows grouped by a 96-bit fingerprint of all 9 source columns (xxhash64 + murmur3 hash over "
                    "the columns with NULL replaced by a sentinel); expected colliding pairs ~ n^2 / 2^97 "
                    "(< 1e-13 for n = 7e7); surplus = rows beyond the first copy")


def _write_keys(spark, path: str, out: str) -> None:
    """Second (and last) CSV scan of the month: per-key counts for every KEY_SETS entry.

    The ``row`` set keeps only fingerprints seen more than once (duplicates), so the
    written Parquet stays small (per-user/product/category/session-user counts).
    """
    view = f"profile_src_{abs(hash(path))}"
    safe = ", ".join(f"coalesce(`{c}`, '{NULL_SENTINEL}')" for c in COLUMNS)
    read_csv(spark, path).selectExpr("*", f"xxhash64({safe}) AS h1", f"hash({safe}) AS h2").createOrReplaceTempView(view)
    sets = ", ".join("(" + ", ".join(cols) + ")" for cols in KEY_SETS.values())
    label = ("CASE WHEN grouping(h1) = 0 THEN 'row' WHEN grouping(user_session) = 0 THEN 'session_user' "
             "WHEN grouping(category_id) = 0 THEN 'category' WHEN grouping(product_id) = 0 THEN 'product' "
             "ELSE 'user' END")
    cols = ", ".join(dict.fromkeys(c for cs in KEY_SETS.values() for c in cs))
    sql = (f"SELECT {cols}, {label} AS gset, count(*) AS `count` FROM {view} "
           f"GROUP BY GROUPING SETS ({sets})")
    (spark.sql(sql).where("gset <> 'row' OR `count` > 1")
     .write.mode("overwrite").partitionBy("gset").parquet(out))
    spark.catalog.dropTempView(view)


def _keys(spark, keys_path: str, gset: str):
    cols = [*KEY_SETS[gset], "count"]
    from pyspark.sql.utils import AnalysisException

    try:
        return spark.read.parquet(f"{keys_path}/gset={gset}").select(*cols)
    except AnalysisException:  # partition absent (e.g. no duplicate rows at all)
        schema = ", ".join(f"`{c}` {'bigint' if c in ('count', 'h1') else 'int' if c == 'h2' else 'string'}"
                           for c in cols)
        return spark.createDataFrame([], schema)


def _quantiles(df, key: str, rows: int, top_n: int = 0) -> dict[str, Any]:
    from pyspark.sql import functions as F

    df = df.where(F.col(key).isNotNull())
    q = df.agg(
        F.count(F.lit(1)).alias("distinct"),
        F.expr(f"percentile(`count`, array({', '.join(map(str, QUANTILES))}))").alias("q"),
        F.max("count").alias("max"),
        F.sum("count").alias("events"),
    ).first()
    out: dict[str, Any] = {
        "distinct": _int(q["distinct"]),
        "events_with_key": _int(q["events"]),
        "events_per_key": {"p50": q["q"][0] if q["q"] else None, "p90": q["q"][1] if q["q"] else None,
                           "p99": q["q"][2] if q["q"] else None, "max": _int(q["max"])},
        "quantile_method": "exact (Spark SQL percentile over per-key counts)",
    }
    if top_n:
        top = df.orderBy(F.col("count").desc(), F.col(key)).limit(top_n).collect()
        top_events = sum(int(r["count"]) for r in top)
        out[f"top{top_n}"] = [{key: r[key], "events": int(r["count"])} for r in top]
        out[f"top{top_n}_share"] = ratio(top_events, rows)
    return out


def _categories(df) -> dict[str, Any]:
    from pyspark.sql import functions as F

    key = F.coalesce(F.col("category_code"), F.concat(F.lit("cid:"), F.col("category_id")))
    r = df.agg(
        F.countDistinct("category_id").alias("category_id"),
        F.countDistinct("category_code").alias("category_code"),
        F.countDistinct(key).alias("category_key"),
        F.countDistinct("brand").alias("brand"),
    ).first()
    multi = (df.where(F.col("category_code").isNotNull()).groupBy("category_id")
             .agg(F.countDistinct("category_code").alias("n")).where("n > 1").count())
    return {
        "distinct_category_id": _int(r["category_id"]),
        "distinct_category_code": _int(r["category_code"]),
        "distinct_category_key_d05": _int(r["category_key"]),
        "distinct_brand": _int(r["brand"]),
        "category_id_with_multiple_codes": multi,
    }


def _sessions(df) -> dict[str, Any]:
    from pyspark.sql import functions as F

    per = df.where(F.col("user_session").isNotNull()).groupBy("user_session").agg(
        F.count(F.col("user_id")).alias("users"))  # rows are distinct (session, user); count() skips NULL users
    r = per.agg(F.count(F.lit(1)).alias("sessions"),
                F.sum(F.when(F.col("users") > 1, 1).otherwise(0)).alias("multi")).first()
    return {"distinct": _int(r["sessions"]), "with_more_than_one_user_id": _int(r["multi"]),
            "method": "exact (GROUPING SETS (user_session, user_id))"}


def _duplicates(df, rows: int) -> dict[str, Any]:
    from pyspark.sql import functions as F

    r = df.agg(
        F.count(F.lit(1)).alias("dup_groups"),
        F.sum(F.col("count") - 1).alias("surplus"),
        F.max("count").alias("max_copies"),
    ).first()
    surplus = _int(r["surplus"])
    return {"distinct_rows": rows - surplus, "duplicate_groups": _int(r["dup_groups"]),
            "duplicate_surplus_rows": surplus, "duplicate_surplus_ratio": ratio(surplus, rows),
            "max_copies_of_one_row": _int(r["max_copies"]) or 1, "method": DUPLICATE_METHOD}


def _samples(users_df, rows: int) -> dict[str, Any]:
    from pyspark.sql import functions as F

    b = (users_df.where(F.col("user_id").isNotNull())
         .withColumn("bucket", F.expr(BUCKET_EXPR)).where(F.col("bucket") < 10)
         .groupBy("bucket").agg(F.count(F.lit(1)).alias("users"), F.sum("count").alias("events")).collect())
    sizes = sample_sizes([r.asDict() for r in b], SAMPLES)
    for v in sizes.values():
        v["event_share"] = ratio(v["events"], rows)
    return {"rule": f"sample_bucket = {BUCKET_EXPR} (user_id as string); S1 = bucket 0, S10 = buckets 0-9",
            **sizes}


def profile_month(spark, path: str, month: str, work_dir: str) -> dict[str, Any]:
    """Two CSV scans: ``basic`` (grouped by event_type) and ``keys`` (GROUPING SETS -> Parquet)."""
    timer = Timer()
    print(f"== month {month}: {path}", flush=True)
    keys = f"{work_dir.rstrip('/')}/{month}/keys"
    res: dict[str, Any] = {"month": month, "input_path": path, "work_paths": {"keys": keys},
                           "csv_scans": 2}
    res.update(timer.run("scan1_basic", lambda: _group_basic(spark, path)))
    rows = res["rows"]
    timer.run("scan2_keys_write", lambda: _write_keys(spark, path, keys))
    res["users"] = timer.run("users_stats", lambda: _quantiles(_keys(spark, keys, "user"), "user_id", rows))
    res["products"] = timer.run("products_stats", lambda: _quantiles(
        _keys(spark, keys, "product"), "product_id", rows, 10))
    res["categories_brands"] = timer.run("categories_stats", lambda: _categories(_keys(spark, keys, "category")))
    res["sessions"] = timer.run("sessions_stats", lambda: _sessions(_keys(spark, keys, "session_user")))
    res["duplicates"] = timer.run("duplicates_stats", lambda: _duplicates(_keys(spark, keys, "row"), rows))
    res["samples_d12"] = timer.run("samples_stats", lambda: _samples(_keys(spark, keys, "user"), rows))
    res["runtime_seconds"] = {"groups": timer.groups, "total": round(sum(timer.groups.values()), 1)}
    return res


def compute_overlap(spark, oct_res: dict[str, Any], nov_res: dict[str, Any]) -> dict[str, Any]:
    from pyspark.sql import functions as F

    start = time.monotonic()

    def keyset(res: dict[str, Any], kind: str, col: str):
        return _keys(spark, res["work_paths"]["keys"], kind).where(F.col(col).isNotNull()).select(col).distinct()

    out: dict[str, Any] = {}
    for name, kind, col in (("users", "user", "user_id"), ("products", "product", "product_id"),
                            ("categories_id", "category", "category_id"),
                            ("categories_code", "category", "category_code"), ("brands", "category", "brand")):
        a, b = keyset(oct_res, kind, col), keyset(nov_res, kind, col)
        out[name] = overlap(a.count(), b.count(), a.join(b, col, "inner").count())

    oct_users = keyset(oct_res, "user", "user_id")
    nov_users = _keys(spark, nov_res["work_paths"]["keys"], "user").where(F.col("user_id").isNotNull())
    warm = nov_users.join(oct_users, "user_id", "inner").agg(F.sum("count").alias("e")).first()["e"]
    warm = _int(warm)
    out["nov_events_from_oct_warm_users"] = {
        "events": warm, "nov_rows": nov_res["rows"], "share": ratio(warm, nov_res["rows"]),
        "definition": "November events whose user_id also occurs in October",
    }
    out["runtime_seconds"] = round(time.monotonic() - start, 1)
    return out


# ------------------------------------------------------------------ driver
def _spark_conf_dict(spark) -> dict[str, str]:
    hidden = ("spark.app.id", "spark.driver.host", "spark.driver.port", "spark.app.startTime", "spark.app.submitTime")
    return {k: v for k, v in sorted(spark.sparkContext.getConf().getAll()) if k not in hidden}


def _write(result: dict[str, Any], out_dir: Path, name: str) -> Path:
    out_dir.mkdir(parents=True, exist_ok=True)
    path = out_dir / name
    path.write_text(json.dumps(result, indent=2, default=str) + "\n", encoding="utf-8")
    return path


def run_profile(spark, inputs: dict[str, str], work_dir: str, settings: Settings | None = None,
                run_id: str | None = None) -> dict[str, Any]:
    """Profile ``inputs`` ({month: path}); computes overlap when months 10 and 11 are present."""
    started = datetime.now(timezone.utc)
    run_id = run_id or started.strftime("%Y%m%dT%H%M%SZ")
    for key, value in JOB_CONF.items():  # also when the session already existed
        spark.conf.set(key, value)
    months = {m: profile_month(spark, p, m, f"{work_dir.rstrip('/')}/{run_id}") for m, p in sorted(inputs.items())}
    result: dict[str, Any] = {
        "run_id": run_id,
        "generated_by": "adaptive_recommender.batch.profile_dataset",
        "started_at_utc": started.isoformat(),
        "provenance": collect_provenance(),
        "input_paths": inputs,
        "work_dir": f"{work_dir.rstrip('/')}/{run_id}",
        "spark_conf": _spark_conf_dict(spark),
        "spark_version": spark.version,
        "months": months,
    }
    if {"10", "11"} <= months.keys():
        print("== overlap October/November", flush=True)
        result["overlap_oct_nov"] = compute_overlap(spark, months["10"], months["11"])
    finished = datetime.now(timezone.utc)
    result["finished_at_utc"] = finished.isoformat()
    result["runtime_seconds_total"] = round((finished - started).total_seconds(), 1)
    return result


def merge_results(spark, a: dict[str, Any], b: dict[str, Any]) -> dict[str, Any]:
    months = {**a["months"], **b["months"]}
    started = datetime.now(timezone.utc)
    merged = {
        "run_id": f"{a['run_id']}+{b['run_id']}",
        "generated_by": "adaptive_recommender.batch.profile_dataset --merge",
        "merged_from": [a["run_id"], b["run_id"]],
        "started_at_utc": min(a["started_at_utc"], b["started_at_utc"]),
        "provenance": collect_provenance(),
        "input_paths": {**a["input_paths"], **b["input_paths"]},
        "spark_conf": a["spark_conf"],
        "spark_version": a["spark_version"],
        "months": months,
        "overlap_oct_nov": compute_overlap(spark, months["10"], months["11"]),
    }
    merged["finished_at_utc"] = datetime.now(timezone.utc).isoformat()
    merged["runtime_seconds_total"] = round(a["runtime_seconds_total"] + b["runtime_seconds_total"]
                                            + (datetime.now(timezone.utc) - started).total_seconds(), 1)
    return merged


def main(argv: list[str] | None = None) -> int:
    from adaptive_recommender.common.spark import build_spark

    parser = argparse.ArgumentParser(description="REES46 dataset profile (Plan 2 P2-T3)")
    parser.add_argument("--month", choices=sorted(MONTH_FILES), default=None)
    parser.add_argument("--merge", nargs=2, metavar="JSON", default=None)
    parser.add_argument("--input-root", default=None, help="default <HDFS_URI>/raw/rees46")
    parser.add_argument("--work-dir", default=None, help="default <HDFS_URI>/tmp/profile")
    parser.add_argument("--output-dir", type=Path, default=EVIDENCE_DIR)
    parser.add_argument("--run-id", default=None)
    args = parser.parse_args(argv)

    settings = Settings.from_env()
    base = settings.hdfs_uri.rstrip("/")
    input_root = (args.input_root or f"{base}/raw/rees46").rstrip("/")
    work_dir = args.work_dir or f"{base}/tmp/profile"
    spark = build_spark("adaptive-recommender-profile-dataset", settings, extra_conf=JOB_CONF)
    try:
        if args.merge:
            a, b = (json.loads(Path(p).read_text(encoding="utf-8")) for p in args.merge)
            result = merge_results(spark, a, b)
            name = f"profile-{a['run_id']}-merged.json"
        else:
            months = [args.month] if args.month else sorted(MONTH_FILES)
            inputs = {m: f"{input_root}/{MONTH_FILES[m]}" for m in months}
            result = run_profile(spark, inputs, work_dir, settings, args.run_id)
            name = f"profile-{result['run_id']}{'-m' + args.month if args.month else ''}.json"
    finally:
        spark.stop()
    path = _write(result, args.output_dir, name)
    print(profile_summary_markdown(result))
    print(f"\nevidence: {path.as_posix()}  (total {result['runtime_seconds_total']} s)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
