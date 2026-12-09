"""P3-T9 replay export: November S10 events from Silver, ordered, one Parquet file per day.

    silver.events WHERE month = 11 AND sample_bucket BETWEEN 0 AND 9
    ORDER BY event_time, event_id

-> ``<out>/S10/day=DD/events.parquet`` (exactly one file per day) + ``<out>/S10/manifest.json``
(rows, first/last event_time, bytes and sha256 per file) + ``<out>/S10/slice_2h/events.parquet``
(2019-11-15 18:00:00 <= event_time < 20:00:00, same ordering) for quick demos.

The job checks that (1) the exported row count equals the Silver filter count, (2) every file is
sorted by (event_time, event_id) and (3) the days follow each other in order. It never writes outside
``--out`` and reads Silver only. ``event_time`` is UTC, stored as a naive ``timestamp[us]`` (microseconds: Spark 3.5 cannot read
nanosecond Parquet timestamps - P3-C1); the written file's real Parquet type is recorded in the manifest.

    python -m adaptive_recommender.batch.export_replay [--run-id <id>] [--out data/generated/replay]
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path
from typing import Any

from adaptive_recommender.batch import lake, quality
from adaptive_recommender.common.lake_rules import SAMPLES

SAMPLE = "S10"
SLICE_START, SLICE_END = "2019-11-15 18:00:00", "2019-11-15 20:00:00"
COLUMNS = ("event_id", "event_time", "event_type", "product_id", "category_id", "category_code", "category_key",
           "brand", "price", "user_id", "user_session", "dup_ordinal")


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def is_sorted(keys: list[tuple[str, str]]) -> bool:
    return all(a <= b for a, b in zip(keys, keys[1:]))


def write_ordered(pdf, path: Path) -> dict[str, Any]:
    """Write one pandas frame (already ordered) as a single Parquet file; verify the order of what was written."""
    import pandas as pd
    import pyarrow as pa
    import pyarrow.parquet as pq

    pdf = pdf.copy()
    time_text = pdf["event_time"]
    pdf["event_time"] = pd.to_datetime(time_text).astype("datetime64[us]")  # not ns: Spark 3.5 rejects TIMESTAMP(NANOS)
    path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pandas(pdf, preserve_index=False)
    pq.write_table(table, path, compression="zstd", coerce_timestamps="us")
    event_time_type = str(pq.read_schema(path).field("event_time").type)
    back = pq.read_table(path, columns=["event_time", "event_id"]).to_pandas()
    keys = list(zip(back["event_time"].dt.strftime("%Y-%m-%d %H:%M:%S"), back["event_id"]))
    return {"rows": len(back), "sorted": is_sorted(keys), "event_time_type": event_time_type,
            "first_event_time": keys[0][0] if keys else None, "last_event_time": keys[-1][0] if keys else None,
            "bytes": path.stat().st_size, "sha256": sha256_file(path)}


def export(spark, tables: lake.LakeTables, out_dir: Path) -> dict[str, Any]:
    from pyspark.sql import functions as F

    lo, hi = SAMPLES[SAMPLE]
    base = (spark.table(tables.silver)
            .where((F.col("month") == 11) & F.col("sample_bucket").between(lo, hi)))
    expected = base.count()
    days = [r[0] for r in base.select("event_date").distinct().orderBy("event_date").collect()]
    sample_dir = out_dir / SAMPLE
    files: list[dict[str, Any]] = []
    total = 0
    prev_last: tuple[str, str] | None = None
    ordered_across_days = True
    for d in days:
        day_df = (base.where(F.col("event_date") == F.lit(d))
                  .select(*[c for c in COLUMNS if c != "event_time"],
                          F.date_format("event_time", "yyyy-MM-dd HH:mm:ss").alias("event_time"))
                  .select(*COLUMNS).orderBy("event_time", "event_id"))
        pdf = day_df.toPandas()
        rel = f"day={d.day:02d}/events.parquet"
        info = write_ordered(pdf, sample_dir / rel)
        first = (pdf["event_time"].iloc[0], pdf["event_id"].iloc[0]) if len(pdf) else None
        if prev_last is not None and first is not None and first < prev_last:
            ordered_across_days = False
        if len(pdf):
            prev_last = (pdf["event_time"].iloc[-1], pdf["event_id"].iloc[-1])
        files.append({"path": rel, "date": str(d), **info})
        total += info["rows"]
        print(f"[replay] {d} rows={info['rows']} sorted={info['sorted']} sha256={info['sha256'][:12]}", flush=True)
    sl = (base.where((F.col("event_time") >= F.lit(SLICE_START).cast("timestamp"))
                     & (F.col("event_time") < F.lit(SLICE_END).cast("timestamp")))
          .select(*[c for c in COLUMNS if c != "event_time"], F.date_format("event_time", "yyyy-MM-dd HH:mm:ss").alias("event_time"))
          .select(*COLUMNS).orderBy("event_time", "event_id"))
    slice_info = write_ordered(sl.toPandas(), sample_dir / "slice_2h" / "events.parquet")
    slice_expected = base.where((F.col("event_time") >= F.lit(SLICE_START).cast("timestamp"))
                                & (F.col("event_time") < F.lit(SLICE_END).cast("timestamp"))).count()
    checks = {"rows_equal_silver_filter_count": total == expected,
              "every_file_sorted": all(f["sorted"] for f in files) and slice_info["sorted"],
              "days_in_order": ordered_across_days,
              "one_file_per_day": len(files) == len(days),
              "event_time_is_timestamp_us": all(f["event_time_type"].startswith("timestamp[us") for f in files)
              and slice_info["event_time_type"].startswith("timestamp[us"),
              "slice_rows_equal_silver_filter_count": slice_info["rows"] == slice_expected}
    manifest = {"sample": SAMPLE, "source": f"{tables.silver} WHERE month = 11 AND sample_bucket BETWEEN {lo} AND {hi}",
                "order": ["event_time", "event_id"], "timezone": "UTC (naive timestamp[us])", "columns": list(COLUMNS),
                "rows": total, "silver_filter_rows": expected, "days": len(days),
                "first_event_time": files[0]["first_event_time"], "last_event_time": files[-1]["last_event_time"],
                "files": files, "slice_2h": {"window": [SLICE_START, SLICE_END], "path": "slice_2h/events.parquet",
                                              "expected_rows": slice_expected, **slice_info},
                "checks": checks, "ok": all(checks.values())}
    (sample_dir / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return manifest


def main(argv: list[str] | None = None) -> int:
    from adaptive_recommender.common.config import Settings

    settings = Settings.from_env()
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--run-id", default=None)
    p.add_argument("--out", default="data/generated/replay")
    args = p.parse_args(argv)
    run_id = args.run_id or lake.new_run_id()
    tables = lake.LakeTables(settings.lake_catalog)
    spark = lake.build_lake_spark(f"export-replay-{run_id}", settings, extra_conf={"spark.sql.session.timeZone": "UTC"})
    clock = lake.Stopwatch()
    try:
        runs = [r[0] for r in spark.table(tables.silver).where("month = 11").select("_silver_run_id").distinct().collect()]
        try:
            gates = {r: quality.require_gate(spark, tables, r, "silver")["check_run_id"] for r in runs}
        except quality.GateNotPassed as exc:
            print(f"[replay] REFUSED: {exc}", file=sys.stderr)
            return 3
        manifest = export(spark, tables, Path(args.out))
        clock.lap("export")
        payload = {"job": "export_replay", "task": "P3-T9", "run_id": run_id, "silver_gates": gates,
                   "out": str(Path(args.out) / SAMPLE), "iceberg_vectorization_enabled": False,
                   "runtime_seconds": clock.marks, "runtime_seconds_total": clock.total, **manifest}
        path = lake.write_manifest(f"replay-export-{run_id}", payload)
        print(f"[replay] rows {manifest['rows']} (Silver filter {manifest['silver_filter_rows']}), {manifest['days']} days, "
              f"checks {manifest['checks']} ; manifest {path} ; {'REPLAY OK' if manifest['ok'] else 'REPLAY FAILED'}")
        return 0 if manifest["ok"] else 1
    finally:
        spark.stop()


if __name__ == "__main__":
    raise SystemExit(main())
