"""P3-T5 course evidence + P3-T6 Iceberg features demo.

Writes ``evidence/batch/course-evidence-<run_id>.md`` for S10 October: a window query, a
pivot/unpivot, the custom aggregation, a broadcast join vs the same join without broadcast,
partition pruning with Iceberg ``files``/``snapshots`` counts, a cache example, and the
Iceberg feature demo (snapshots, ``VERSION AS OF``, ``ADD COLUMN``, partition-spec evolution).
Every ``explain("formatted")`` output is stored verbatim. The demos only ever write to
``lake.scratch.*``; Silver and Gold are read-only here. Timings are single measurements taken with
``spark.sql.iceberg.vectorization.enabled=false`` (usage evidence; the real comparisons are P7).

    python -m adaptive_recommender.batch.course_evidence --gold-run-id <gold run_id> [--run-id <id>]
"""

from __future__ import annotations

import argparse
import inspect
import json
import sys
import time
from pathlib import Path
from typing import Any

from adaptive_recommender.batch import build_gold, build_silver, lake, quality
from adaptive_recommender.common.lake_rules import BUCKET_EXPR

EVIDENCE_BATCH = Path("evidence/batch")
SCRATCH_TABLES = ("tt_demo", "part_demo")  # the only tables this job may drop/create


def explain_formatted(df) -> str:
    """The text of ``df.explain("formatted")`` (captured, not printed)."""
    mode = df._sc._jvm.org.apache.spark.sql.execution.ExplainMode.fromString("formatted")
    return df._jdf.queryExecution().explainString(mode)


def timed(fn) -> tuple[Any, float]:
    t = time.monotonic()
    out = fn()
    return out, round(time.monotonic() - t, 2)


class Report:
    def __init__(self) -> None:
        self.parts: list[str] = []
        self.facts: dict[str, Any] = {}

    def h(self, level: int, text: str) -> None:
        self.parts.append(f"\n{'#' * level} {text}\n")

    def p(self, text: str) -> None:
        self.parts.append(text + "\n")

    def code(self, text: str, lang: str = "") -> None:
        self.parts.append(f"```{lang}\n{text.rstrip()}\n```\n")

    def table(self, rows: list[dict[str, Any]], limit: int = 15) -> None:
        if not rows:
            self.p("_(no rows)_")
            return
        cols = list(rows[0].keys())
        lines = ["| " + " | ".join(cols) + " |", "|" + "|".join("---" for _ in cols) + "|"]
        for r in rows[:limit]:
            lines.append("| " + " | ".join(str(r[c]) for c in cols) + " |")
        self.parts.append("\n".join(lines) + "\n")

    def text(self) -> str:
        return "\n".join(self.parts)


def rows_of(df, n: int = 15) -> list[dict[str, Any]]:
    return [r.asDict() for r in df.limit(n).collect()]


# ------------------------------------------------------------------ sections
def section_window(rep: Report, spark, inp) -> None:
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    rep.h(2, "1. Window function: rolling 7-day views per category (S10, October)")
    daily = (inp.where(F.col("event_type") == "view")
             .groupBy("category_key", "event_date").agg(F.count(F.lit(1)).alias("views"))
             .withColumn("day_no", F.datediff("event_date", F.lit("2019-10-01").cast("date"))))
    w = Window.partitionBy("category_key").orderBy("day_no").rangeBetween(-6, 0)
    df = daily.withColumn("views_7d", F.sum("views").over(w))
    top = df.where(F.col("event_date") == F.lit("2019-10-31").cast("date")).orderBy(F.desc("views_7d")).limit(10)
    rep.p("`range between 6 preceding and current row` over `day_no` (calendar days, so a missing day is a gap, "
          "not a shifted row). The window needs all rows of one category in one partition: see the `Exchange "
          "hashpartitioning(category_key)` + `Sort` + `Window` nodes in the plan.")
    rep.table(rows_of(top))
    rep.code(explain_formatted(top))


def section_pivot(rep: Report, spark, inp) -> None:
    from pyspark.sql import functions as F

    rep.h(2, "2. Pivot / unpivot (event types per category, S10 October)")
    cats = [r[0] for r in inp.groupBy("category_key").count().orderBy(F.desc("count")).limit(5).collect()]
    base = inp.where(F.col("category_key").isin(cats)).groupBy("category_key", "event_type").count()
    wide = (base.groupBy("category_key").pivot("event_type", ["view", "cart", "purchase"]).agg(F.sum("count")))
    long = wide.unpivot("category_key", ["view", "cart", "purchase"], "event_type", "events")
    rep.p("Pivot with an explicit value list (no extra job to discover the values), then `DataFrame.unpivot` back "
          "to the long shape. The Gold job uses the same pair for `user_profiles` / `user_category_long` and checks "
          "that the wide cell sum equals the long event sum (quality check `pivot_unpivot_consistent`).")
    rep.p("Wide:")
    rep.table(rows_of(wide.orderBy("category_key")))
    rep.p("Long (unpivot):")
    rep.table(rows_of(long.orderBy("category_key", "event_type"), 20), 20)
    rep.p("Plan of the pivot:")
    rep.code(explain_formatted(wide))
    rep.facts["pivot_wide_sum"] = int(wide.agg(sum_cols(["view", "cart", "purchase"])).collect()[0][0] or 0)
    rep.facts["unpivot_long_sum"] = int(long.agg(F.sum("events")).collect()[0][0] or 0)


def sum_cols(cols: list[str]):
    from pyspark.sql import functions as F

    expr = None
    for c in cols:
        term = F.coalesce(F.sum(c), F.lit(0))
        expr = term if expr is None else expr + term
    return expr


def section_custom_agg(rep: Report, spark, inp, tables: lake.LakeTables, gold_run_id: str) -> None:
    from pyspark.sql import functions as F

    rep.h(2, "3. Custom aggregation: median intra-session gap per user (`applyInPandas`)")
    rep.p("No built-in aggregate does this: each user's events must be ordered by time inside every session, "
          "differenced, and only then reduced to a median. `groupBy(user_id).applyInPandas` gives each user's rows "
          "to one pandas function (grouped-map Arrow UDF). Source of the function used by the Gold job:")
    rep.code(inspect.getsource(build_gold._median_gap), "python")
    sub = inp.where(F.expr(f"{BUCKET_EXPR} = 0"))  # the S1 slice of the S10 input (same hash as Silver's sample_bucket)
    gaps = build_gold.median_session_gaps(sub)
    stats, secs = timed(lambda: gaps.agg(F.count(F.lit(1)).alias("users"),
                                         F.sum(F.when(F.col("median_intra_session_gap_s").isNotNull(), 1).otherwise(0))
                                         .alias("users_with_gap"),
                                         F.percentile_approx("median_intra_session_gap_s", 0.5, 10000).alias("median"))
                        .collect()[0].asDict())
    rep.p(f"Run on the October `sample_bucket = 0` slice of S10 (S1, {secs} s): `{json.dumps(stats)}`.")
    prof = (spark.table(tables.gold("user_profiles")).where(F.col("run_id") == gold_run_id)
            .select("user_id", "sessions", "median_intra_session_gap_s").orderBy(F.desc("sessions")).limit(8))
    rep.p(f"Stored result in Gold run `{gold_run_id}` (`user_profiles.median_intra_session_gap_s`), top users by sessions:")
    rep.table(rows_of(prof))
    rep.p("Plan (note `FlatMapGroupsInPandas` / `ArrowEvalPython` after the hash exchange on `user_id`):")
    rep.code(explain_formatted(gaps))


def section_joins(rep: Report, spark, inp, tables: lake.LakeTables, gold_run_id: str) -> None:
    from pyspark.sql import functions as F

    rep.h(2, "4. Broadcast hash join vs sort-merge join")
    ps = spark.table(tables.gold("product_stats")).where(F.col("run_id") == gold_run_id).select("product_id", "brand")
    events = inp.select("product_id", "event_type")
    saved = {k: spark.conf.get(k, None) for k in ("spark.sql.adaptive.enabled", "spark.sql.autoBroadcastJoinThreshold")}
    spark.conf.set("spark.sql.adaptive.enabled", "false")  # plans stay readable; AQE could turn SMJ into BHJ at runtime
    try:
        def run_variant(label: str, broadcast: bool):
            right = F.broadcast(ps) if broadcast else ps
            joined = events.join(right, "product_id").groupBy("brand").count().orderBy(F.desc("count"))
            if broadcast:
                spark.conf.set("spark.sql.autoBroadcastJoinThreshold", saved["spark.sql.autoBroadcastJoinThreshold"] or "10485760")
            else:
                spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
            plan = explain_formatted(joined)
            rows, secs = timed(lambda: joined.limit(5).collect())
            return plan, secs, [r.asDict() for r in rows]

        plan_b, secs_b, top_b = run_variant("broadcast", True)
        plan_s, secs_s, top_s = run_variant("sort-merge", False)
    finally:
        for k, v in saved.items():
            if v is None:
                spark.conf.unset(k)
            else:
                spark.conf.set(k, v)
    rep.p("Query: S10 October events JOIN `gold.product_stats` (run `" + gold_run_id + "`) ON product_id, "
          "count per brand. AQE disabled for the two plans so the physical join stays the one that was planned.")
    rep.p(f"**With `broadcast(product_stats)`** (single measurement, {secs_b} s; contains `BroadcastHashJoin`: "
          f"{'BroadcastHashJoin' in plan_b}):")
    rep.code(plan_b)
    rep.p(f"**Without broadcast** (`spark.sql.autoBroadcastJoinThreshold=-1`; single measurement, {secs_s} s; contains "
          f"`SortMergeJoin`: {'SortMergeJoin' in plan_s}):")
    rep.code(plan_s)
    rep.p("Same answer: " + str(top_b == top_s) + ". Both sides of the sort-merge join are shuffled and sorted by "
          "`product_id`; the broadcast variant ships the small side to every task and avoids shuffling the large side.")
    rep.facts["broadcast"] = {"seconds": secs_b, "has_BroadcastHashJoin": "BroadcastHashJoin" in plan_b}
    rep.facts["sort_merge"] = {"seconds": secs_s, "has_SortMergeJoin": "SortMergeJoin" in plan_s}
    rep.facts["join_results_equal"] = top_b == top_s


def section_pruning(rep: Report, spark, tables: lake.LakeTables) -> None:
    from pyspark.sql import functions as F

    rep.h(2, "5. Partition pruning on `days(event_time)` (Iceberg metadata)")
    day = "2019-10-15"
    meta = spark.sql(f"SELECT count(*) AS files_total, sum(record_count) AS records_total, "
                     f"sum(CASE WHEN partition.event_time_day = DATE'{day}' THEN 1 ELSE 0 END) AS files_{day.replace('-', '_')}, "
                     f"sum(CASE WHEN partition.event_time_day = DATE'{day}' THEN record_count ELSE 0 END) AS records_{day.replace('-', '_')} "
                     f"FROM {tables.silver}.files").collect()[0].asDict()
    snaps = spark.sql(f"SELECT count(*) AS snapshots FROM {tables.silver}.snapshots").collect()[0].asDict()
    parts = spark.sql(f"SELECT count(*) AS partitions FROM {tables.silver}.partitions").collect()[0].asDict()
    where_day = f"event_time >= TIMESTAMP'{day} 00:00:00' AND event_time < TIMESTAMP'{day} 23:59:59.999999'"
    pruned = build_silver._scan_metrics(spark, f"SELECT count(*) AS n FROM {tables.silver} WHERE {where_day}")
    full = build_silver._scan_metrics(spark, f"SELECT count(*) AS n FROM {tables.silver}")
    rep.p("`lake.silver.events` is partitioned by the hidden transform `days(event_time)`: the query below filters "
          "on `event_time` only; Iceberg maps it to partition values and skips whole files.")
    rep.code(json.dumps({"metadata": {**{k: int(v or 0) for k, v in meta.items()}, **snaps, **parts},
                         "scan_one_day": pruned, "scan_whole_table": full}, indent=2, default=str), "json")
    plan = explain_formatted(spark.sql(f"SELECT count(*) AS n FROM {tables.silver} WHERE {where_day}"))
    rep.p("Plan of the one-day query (the `BatchScan` node shows the pushed `event_time` filters):")
    rep.code(plan)
    rep.facts["pruning"] = {"day": day, "metadata": {k: int(v or 0) for k, v in meta.items()}, **snaps, **parts,
                            "one_day_resultDataFiles": pruned.get("resultDataFiles"),
                            "one_day_skippedDataFiles": pruned.get("skippedDataFiles"),
                            "full_resultDataFiles": full.get("resultDataFiles")}


def section_cache(rep: Report, spark, inp) -> None:
    from pyspark.sql import functions as F

    rep.h(2, "6. Cache: three repeated actions, cached vs not (S10 October)")
    agg = inp.groupBy("category_key", "event_type").agg(F.count(F.lit(1)).alias("n"),
                                                         F.countDistinct("user_id").alias("users"))
    uncached = [timed(lambda: agg.count())[1] for _ in range(3)]
    cached = agg.cache()
    try:
        first = timed(lambda: cached.count())[1]  # materialises the cache
        rest = [timed(lambda: cached.count())[1] for _ in range(2)]
    finally:
        cached.unpersist()
    rep.table([{"variant": "not cached", "action 1 (s)": uncached[0], "action 2 (s)": uncached[1], "action 3 (s)": uncached[2]},
               {"variant": "cache() then count", "action 1 (s)": first, "action 2 (s)": rest[0], "action 3 (s)": rest[1]}])
    rep.p("Without `cache()` every action re-reads Silver and recomputes the aggregation; with it only the first "
          "action pays (it also materialises the cache). Single measurements, usage evidence only.")
    rep.facts["cache_seconds"] = {"uncached": uncached, "cached": [first, *rest]}


def section_iceberg(rep: Report, spark, tables: lake.LakeTables) -> None:
    from pyspark.sql import functions as F

    rep.h(2, "7. Iceberg features (lake.scratch.* only)")
    lake.ensure_namespaces(spark, tables, ["scratch"])
    tt, part = (tables.scratch(n) for n in SCRATCH_TABLES)
    for t in (tt, part):
        assert t.split(".")[-2] == "scratch" and t.split(".")[-1] in SCRATCH_TABLES, t  # never drop anything else
        spark.sql(f"DROP TABLE IF EXISTS {t} PURGE")

    rep.h(3, "7.1 Snapshots of the real Silver table (read-only)")
    silver_snaps = spark.sql(f"SELECT snapshot_id, committed_at, operation, summary['total-records'] AS total_records, "
                             f"summary['added-records'] AS added_records FROM {tables.silver}.snapshots ORDER BY committed_at")
    rep.code(f"SELECT snapshot_id, committed_at, operation, summary['total-records'], ... FROM {tables.silver}.snapshots", "sql")
    rep.table(rows_of(silver_snaps, 20), 20)

    rep.h(3, "7.2 Time travel on `" + tt + "`")
    spark.sql(f"CREATE TABLE {tt} (id BIGINT, label STRING) USING iceberg")
    spark.sql(f"INSERT INTO {tt} VALUES (1,'a'),(2,'b'),(3,'c')")
    first = spark.sql(f"SELECT snapshot_id FROM {tt}.snapshots ORDER BY committed_at LIMIT 1").collect()[0][0]
    spark.sql(f"INSERT INTO {tt} VALUES (4,'d'),(5,'e')")  # the deliberate second append
    snaps = spark.sql(f"SELECT snapshot_id, operation, summary['total-records'] AS total_records FROM {tt}.snapshots "
                      f"ORDER BY committed_at")
    now_n = spark.sql(f"SELECT count(*) FROM {tt}").collect()[0][0]
    then_n = spark.sql(f"SELECT count(*) FROM {tt} VERSION AS OF {first}").collect()[0][0]
    rep.code(f"SELECT count(*) FROM {tt}                      -- {now_n}\nSELECT count(*) FROM {tt} VERSION AS OF {first}  -- {then_n}", "sql")
    rep.table(rows_of(snaps))
    rep.facts["time_travel"] = {"first_snapshot_id": first, "count_now": int(now_n), "count_version_as_of_first": int(then_n)}

    rep.h(3, "7.3 Schema evolution (`ADD COLUMN`, metadata-only)")
    spark.sql(f"ALTER TABLE {tt} ADD COLUMN score DOUBLE")
    spark.sql(f"INSERT INTO {tt} VALUES (6,'f',0.5)")
    rep.code(f"ALTER TABLE {tt} ADD COLUMN score DOUBLE", "sql")
    rep.table(rows_of(spark.table(tt).orderBy("id"), 10))
    old_after = spark.sql(f"SELECT count(*) FROM {tt} VERSION AS OF {first}").collect()[0][0]
    rep.p(f"Old rows read `score = NULL` (no rewrite); the first snapshot still returns {old_after} rows.")

    rep.h(3, "7.4 Partition-spec evolution on `" + part + "`")
    spark.sql(f"CREATE TABLE {part} (id BIGINT, ts TIMESTAMP, v STRING) USING iceberg PARTITIONED BY (days(ts))")
    spark.sql(f"INSERT INTO {part} VALUES (1, TIMESTAMP'2019-10-01 10:00:00','a'),(2, TIMESTAMP'2019-10-02 11:00:00','b')")
    spark.sql(f"ALTER TABLE {part} ADD PARTITION FIELD bucket(4, id)")
    spark.sql(f"INSERT INTO {part} VALUES (3, TIMESTAMP'2019-10-03 12:00:00','c'),(4, TIMESTAMP'2019-10-03 13:00:00','d')")
    rep.code(f"ALTER TABLE {part} ADD PARTITION FIELD bucket(4, id)", "sql")
    files = spark.sql(f"SELECT spec_id, partition, record_count FROM {part}.files ORDER BY spec_id, partition")
    rep.p("Data files keep the spec they were written with (`spec_id` 0 = `days(ts)` only, 1 = `days(ts), bucket(4,id)`); "
          "no old file was rewritten:")
    rep.table([{"spec_id": r["spec_id"], "partition": str(r["partition"]), "record_count": r["record_count"]}
               for r in files.collect()], 10)
    rep.facts["partition_evolution"] = {"specs": sorted({r["spec_id"] for r in files.collect()})}
    rep.facts["scratch_tables"] = [tt, part]


def main(argv: list[str] | None = None) -> int:
    from adaptive_recommender.common.config import Settings

    settings = Settings.from_env()
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--gold-run-id", required=True)
    p.add_argument("--run-id", default=None)
    args = p.parse_args(argv)
    run_id = args.run_id or lake.new_run_id()
    tables = lake.LakeTables(settings.lake_catalog)
    spark = lake.build_lake_spark(f"course-evidence-{run_id}", settings)
    clock = lake.Stopwatch()
    try:
        try:
            quality.require_gate(spark, tables, args.gold_run_id, "gold")
        except quality.GateNotPassed as exc:
            print(f"[course-evidence] REFUSED: {exc}", file=sys.stderr)
            return 3
        inp = build_gold.october_input(spark, tables, "S10")
        guard = build_gold.assert_october_only(inp)
        rep = Report()
        rep.parts.append(f"# Course evidence - S10 October (P3-T5 + P3-T6)\n\n"
                         f"- run_id `{run_id}`, Gold run `{args.gold_run_id}`, Silver runs `{guard['silver_run_ids']}`\n"
                         f"- input: {guard['rows']} Silver rows, max(event_time) = {guard['max_event_time']} (October only)\n"
                         f"- `spark.sql.iceberg.vectorization.enabled=false`; shuffle partitions "
                         f"{spark.conf.get('spark.sql.shuffle.partitions')}; driver memory "
                         f"{spark.sparkContext.getConf().get('spark.driver.memory', '?')}; master "
                         f"{spark.sparkContext.master}\n"
                         f"- every plan below is `df.explain(\"formatted\")` output stored verbatim; timings are single "
                         f"measurements (usage evidence, the comparisons that count are P7)\n")
        for name, fn in (("window", lambda: section_window(rep, spark, inp)),
                         ("pivot", lambda: section_pivot(rep, spark, inp)),
                         ("custom aggregation", lambda: section_custom_agg(rep, spark, inp, tables, args.gold_run_id)),
                         ("joins", lambda: section_joins(rep, spark, inp, tables, args.gold_run_id)),
                         ("pruning", lambda: section_pruning(rep, spark, tables)),
                         ("cache", lambda: section_cache(rep, spark, inp)),
                         ("iceberg", lambda: section_iceberg(rep, spark, tables))):
            fn()
            clock.lap(name)
        EVIDENCE_BATCH.mkdir(parents=True, exist_ok=True)
        path = EVIDENCE_BATCH / f"course-evidence-{run_id}.md"
        path.write_text(rep.text(), encoding="utf-8", newline="\n")
        lake.write_manifest(f"course-evidence-{run_id}", {"job": "course_evidence", "task": "P3-T5/T6", "run_id": run_id,
                                                           "gold_run_id": args.gold_run_id, "report": path.as_posix(),
                                                           "facts": rep.facts, "runtime_seconds": clock.marks,
                                                           "runtime_seconds_total": clock.total,
                                                           "iceberg_vectorization_enabled": False})
        print(f"[course-evidence] wrote {path.as_posix()} ; facts {json.dumps(rep.facts, default=str)[:900]}")
        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
