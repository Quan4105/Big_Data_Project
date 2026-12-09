"""P3-T1 Bronze: land the raw REES46 CSVs as-is in ``lake.bronze.rees46_events``.

All 9 source columns stay strings exactly as read (explicit schema, ``inferSchema`` off),
plus lineage ``_source_file`` (file name), ``_ingested_at`` and ``_job_id`` (= run_id).
Partition ``identity(_source_file)``; append-only. A second load of the same file is
refused unless ``--replace-source`` (then ``DELETE WHERE _source_file = ...`` and a new
append snapshot). Acceptance: rows per file == the P2 profile row count.

    python -m adaptive_recommender.batch.build_bronze --month 10 --run-id <id>
"""

from __future__ import annotations

import argparse
import sys
from typing import Any

from adaptive_recommender.batch import lake
from adaptive_recommender.batch.rees46_reader import raw_path, read_raw_csv
from adaptive_recommender.common.config import Settings
from adaptive_recommender.common.lake_rules import MONTH_FILES

EXIT_REFUSED = 3


class BronzeExists(RuntimeError):
    pass


def bronze_rows(spark, tables: lake.LakeTables, source_file: str) -> int:
    from pyspark.sql import functions as F

    return spark.table(tables.bronze).where(F.col("_source_file") == source_file).count()


def ingest_file(spark, tables: lake.LakeTables, path: str, source_file: str, run_id: str,
                replace: bool = False) -> dict[str, Any]:
    from pyspark.sql import functions as F

    lake.create_bronze(spark, tables)
    existing = bronze_rows(spark, tables, source_file)
    if existing and not replace:
        raise BronzeExists(f"{tables.bronze} already holds {existing} rows for _source_file={source_file!r}; "
                           f"Bronze is append-only - re-run with --replace-source to reload it.")
    deleted = 0
    if existing:
        spark.sql(f"DELETE FROM {tables.bronze} WHERE _source_file = '{source_file}'")
        deleted = existing
    ingested_at = lake.utc_now()
    df = (read_raw_csv(spark, path)
          .withColumn("_source_file", F.lit(source_file))
          .withColumn("_ingested_at", F.lit(ingested_at).cast("timestamp"))
          .withColumn("_job_id", F.lit(run_id)))
    df.writeTo(tables.bronze).append()
    rows = bronze_rows(spark, tables, source_file)
    return {"source_file": source_file, "input_path": path, "rows": rows, "replaced_rows": deleted,
            "ingested_at": ingested_at.isoformat()}


def main(argv: list[str] | None = None) -> int:
    settings = Settings.from_env()
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--month", choices=("10", "11", "all"), default="all")
    p.add_argument("--input-root", default=f"{settings.hdfs_uri}/raw/rees46")
    p.add_argument("--replace-source", action="store_true")
    p.add_argument("--run-id", default=None)
    p.add_argument("--skip-if-loaded", action="store_true",
                   help="orchestration (P11-T2): a file that is already in Bronze is left alone and the job exits 0 (append-only: nothing to do)")
    p.add_argument("--profile-json", default=str(lake.DEFAULT_PROFILE))
    args = p.parse_args(argv)

    run_id = args.run_id or lake.new_run_id()
    months = ["10", "11"] if args.month == "all" else [args.month]
    profile = lake.load_profile(args.profile_json)
    tables = lake.LakeTables(settings.lake_catalog)
    spark = lake.build_lake_spark(f"bronze-{run_id}", settings)
    clock = lake.Stopwatch()
    results, ok = [], True
    try:
        for m in months:
            src = MONTH_FILES[m]
            if args.skip_if_loaded and lake.table_exists(spark, tables.bronze) and bronze_rows(spark, tables, src) > 0:
                n = bronze_rows(spark, tables, src)
                print(f"[bronze] {src}: already landed ({n:,} rows) - skipped (--skip-if-loaded); BRONZE UP TO DATE", flush=True)
                continue
            try:
                info = ingest_file(spark, tables, raw_path(args.input_root, m), src, run_id, args.replace_source)
            except BronzeExists as exc:
                print(f"[bronze] REFUSED: {exc}", file=sys.stderr)
                return EXIT_REFUSED
            expected = profile["months"][m]["rows"]
            info.update({"expected_rows_profile": expected, "rows_match_profile": info["rows"] == expected,
                         "runtime_seconds": clock.lap(f"bronze {src}")})
            ok &= info["rows_match_profile"]
            print(f"[bronze] {src}: rows={info['rows']:,} profile={expected:,} "
                  f"{'MATCH' if info['rows_match_profile'] else 'MISMATCH'}", flush=True)
            results.append(info)
        snaps = lake.snapshots(spark, tables.bronze)
        files = spark.sql(f"SELECT partition._source_file AS f, count(*) AS n, sum(file_size_in_bytes) AS b, "
                          f"sum(record_count) AS r FROM {tables.bronze}.files GROUP BY 1 ORDER BY 1").collect()
        manifest = {
            "job": "bronze", "task": "P3-T1", "run_id": run_id, "table": tables.bronze,
            "profile_json": args.profile_json, "files": results,
            "data_files": [{"source_file": r["f"], "files": r["n"], "bytes": r["b"], "records": r["r"]} for r in files],
            "snapshots": snaps, "history": lake.history(spark, tables.bronze),
            "spark_conf": {k: v for k, v in spark.sparkContext.getConf().getAll() if k.startswith("spark.sql.")
                           or k in ("spark.master", "spark.driver.memory")},
            "runtime_seconds_total": clock.total, "ok": ok,
        }
        path = lake.write_manifest(f"bronze-{run_id}", manifest)
        print(f"[bronze] manifest: {path} ; {'BRONZE OK' if ok else 'BRONZE FAILED (row count mismatch)'}")
        return 0 if ok else 1
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
