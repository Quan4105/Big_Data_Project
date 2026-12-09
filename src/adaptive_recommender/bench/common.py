"""Shared scaffolding for the batch benchmarks (B1-B3): Spark session, args, one result file per factor value."""

from __future__ import annotations

import argparse
import hashlib
import re
import shutil
from pathlib import Path
from typing import Any

from adaptive_recommender.bench import harness

JOIN_STRATEGY = re.compile(r"(BroadcastHashJoin|SortMergeJoin|ShuffledHashJoin|BroadcastNestedLoopJoin|CartesianProduct)")


def parse_args(description: str, extra: list[tuple[str, dict[str, Any]]] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description=description)
    p.add_argument("--run-id", required=True, help="suite run id (shared by every result file of this invocation)")
    p.add_argument("--reps", type=int, default=5)
    p.add_argument("--warmups", type=int, default=1)
    p.add_argument("--only", default=None, help="comma list of variant names")
    for name, kw in extra or []:
        p.add_argument(name, **kw)
    return p.parse_args()


def spark_session(app: str, extra: dict[str, str] | None = None) -> Any:
    from adaptive_recommender.batch import lake

    return lake.build_lake_spark(app, extra_conf=extra)


def hdfs_bytes(spark: Any, path: str) -> int:
    jvm = spark.sparkContext._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    p = jvm.org.apache.hadoop.fs.Path(path)
    fs = p.getFileSystem(conf)
    return int(fs.getContentSummary(p).getLength())


def local_dir_bytes(path: str) -> tuple[int, int]:
    files = [f for f in Path(path).rglob("*.parquet")]
    return sum(f.stat().st_size for f in files), len(files)


def free_gib(path: str = "/app") -> float:
    return round(shutil.disk_usage(path).free / 1024 ** 3, 2)


def plan_signature(plan: str) -> dict[str, Any]:
    """Join strategies found in a physical plan and a hash of the plan with expression ids / sizes removed."""
    normal = re.sub(r"#\d+L?|\[plan_id=\d+\]|plan_id=\d+|\b\d+(\.\d+)? (KiB|MiB|GiB|B)\b|\bisFinalPlan=\w+", "", plan)
    normal = re.sub(r"hdfs://\S+|file:/\S+", "<path>", normal)
    return {"join_strategies": sorted(set(JOIN_STRATEGY.findall(plan))), "plan_hash": hashlib.sha1(normal.encode()).hexdigest()[:12],
            "adaptive": "AdaptiveSparkPlan" in plan}


def executed_plan(df: Any) -> str:
    """The executed physical plan as text (the final plan once an AQE query has run)."""
    return df._jdf.queryExecution().executedPlan().toString()


def selected(args: argparse.Namespace, name: str) -> bool:
    return not args.only or name in {s.strip() for s in args.only.split(",")}
