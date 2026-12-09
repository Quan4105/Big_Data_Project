"""Benchmark harness: result files per plan2 §7.2, warm-up + repetitions, machine / version / config snapshots.

Rules enforced by ``validate_result`` (§7.1): fixed workload, one factor, >= 1 warm-up and >= 3 measured repetitions,
``measured: true``, median and spread, machine / versions / spark_conf / workload / factor / units, Docker memory limit,
host free memory before / min / after (P5-C2), ``spark.sql.iceberg.vectorization.enabled`` stated, git commit + dirty flag.
Result files are written by code only; the host wrapper (``scripts/tasks.py bench``) adds host-side facts (host free
memory, services stopped) with ``attach_host_resources`` after the job - never by hand.
"""

from __future__ import annotations

import json
import os
import platform
import statistics
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

BENCH_DIR = Path("evidence/benchmarks")
HOST_DIR = Path("data/generated/bench")
UNITS = {"runtime": "s", "bytes": "B", "rate": "events/s", "latency": "ms"}
REQUIRED = ("benchmark", "run_id", "git_commit", "measured", "started_at", "finished_at", "machine", "versions", "spark_conf",
            "workload", "factor", "repetitions", "summary", "units", "notes", "raw_paths", "host_resources")
MIN_REPS = 3


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def new_suite_id() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def host_info_path(suite_id: str) -> Path:
    return HOST_DIR / f"host-{suite_id}.json"


def read_host_info(suite_id: str) -> dict[str, Any]:
    p = host_info_path(suite_id)
    return json.loads(p.read_text(encoding="utf-8")) if p.is_file() else {}


def percentile(values: list[float], q: float) -> float:
    ordered = sorted(values)
    k = (len(ordered) - 1) * q
    lo, hi = int(k), min(int(k) + 1, len(ordered) - 1)
    return ordered[lo] + (ordered[hi] - ordered[lo]) * (k - lo)


def spread(values: list[float]) -> dict[str, float]:
    """Median and spread of a list of measurements."""
    if not values:
        return {"n": 0}
    return {"n": len(values), "median": round(statistics.median(values), 4), "min": round(min(values), 4),
            "max": round(max(values), 4), "p95": round(percentile(values, 0.95), 4),
            "stdev": round(statistics.pstdev(values), 4) if len(values) > 1 else 0.0}


def runtime_summary(reps: list[dict[str, Any]]) -> dict[str, Any]:
    vals = [float(r["runtime_s"]) for r in reps if r.get("runtime_s") is not None and not r.get("error")]
    s = spread(vals)
    return {"runtime_s_median": s.get("median"), "runtime_s_min": s.get("min"), "runtime_s_max": s.get("max"),
            "runtime_s_p95": s.get("p95"), "runtime_s_stdev": s.get("stdev"), "ok_repetitions": s["n"], "failed_repetitions":
            sum(1 for r in reps if r.get("error"))}


def _container_memory_mb() -> int | None:
    try:
        for line in Path("/proc/meminfo").read_text().splitlines():
            if line.startswith("MemTotal:"):
                return int(line.split()[1]) // 1024
    except OSError:
        return None
    return None


def _cpu_model() -> str:
    try:
        for line in Path("/proc/cpuinfo").read_text().splitlines():
            if line.lower().startswith("model name"):
                return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return platform.processor() or "unknown"


def machine_info(host: dict[str, Any]) -> dict[str, Any]:
    """Host facts come from the wrapper (host OS, CPU, RAM, Docker limit); the container adds its own view."""
    return {"host_os": host.get("host_os", "unknown"), "cpu": host.get("cpu", _cpu_model()),
            "logical_cores": host.get("logical_cores", os.cpu_count()), "ram_gb": host.get("ram_gb"),
            "docker_mem_limit_gb": host.get("docker_mem_limit_gb"), "docker_cpus": host.get("docker_cpus"),
            "container_os": platform.platform(), "container_cpu_model": _cpu_model(), "container_logical_cores": os.cpu_count(),
            "container_mem_total_mb": _container_memory_mb(), "single_physical_machine": True}


def versions(spark: Any | None = None) -> dict[str, Any]:
    out: dict[str, Any] = {"python": platform.python_version(), "iceberg": "1.6.1", "kafka": "3.7.0", "cassandra": "4.1"}
    try:
        import pyspark

        out["spark"] = pyspark.__version__
        out["pyspark"] = pyspark.__version__
    except ImportError:
        pass
    return out


def conf_snapshot(spark: Any) -> dict[str, str]:
    conf = {k: v for k, v in spark.sparkContext.getConf().getAll()}
    for k in ("spark.sql.iceberg.vectorization.enabled", "spark.sql.adaptive.enabled", "spark.sql.autoBroadcastJoinThreshold",
              "spark.sql.shuffle.partitions", "spark.sql.parquet.compression.codec"):
        try:
            conf[k] = str(spark.conf.get(k))
        except Exception:  # noqa: BLE001 - key not set in this session
            conf.setdefault(k, "unset")
    return dict(sorted(conf.items()))


def validate_result(doc: dict[str, Any]) -> list[str]:
    """Return the list of schema / protocol violations (empty = valid)."""
    errs = [f"missing key: {k}" for k in REQUIRED if k not in doc]
    if errs:
        return errs
    if doc["measured"] is not True:
        errs.append("measured must be true")
    reps = doc["repetitions"]
    wins = doc.get("windows") or []
    if len(reps) < MIN_REPS and len(wins) < MIN_REPS:
        errs.append(f"{len(reps)} measured repetitions and {len(wins)} windows < {MIN_REPS}")
    if not reps and wins and "window_kind" not in doc.get("summary", {}):
        errs.append("windows without summary.window_kind (windows are not independent repetitions, D-32)")
    warm = doc.get("warmups") or ([doc["warmup"]] if doc.get("warmup") else [])
    if not warm:
        errs.append("no warm-up recorded")
    for k in ("host_os", "cpu", "logical_cores", "ram_gb", "docker_mem_limit_gb"):
        if doc["machine"].get(k) in (None, "", "unknown"):
            errs.append(f"machine.{k} missing")
    for k in ("spark",):
        if k not in doc["versions"]:
            errs.append(f"versions.{k} missing")
    if "spark.sql.iceberg.vectorization.enabled" not in doc["spark_conf"]:
        errs.append("spark.sql.iceberg.vectorization.enabled not stated")
    if not {"name", "value"} <= set(doc["factor"]):
        errs.append("factor needs name and value")
    if not doc["git_commit"] or "worktree_dirty" not in doc:
        errs.append("git_commit / worktree_dirty missing")
    hr = (doc["host_resources"].get("host_free_memory_mb") if isinstance(doc["host_resources"], dict) else None) or {}
    if not {"before", "min_sampled", "after"} <= set(hr):
        errs.append("host_resources.host_free_memory_mb needs before / min_sampled / after (attached by the wrapper)")
    if not doc["summary"]:
        errs.append("summary empty")
    return errs


def result_path(bench: str, run_id: str) -> Path:
    return BENCH_DIR / bench.split("_")[0].lower() / f"{run_id}.json"


def make_result(*, benchmark: str, run_id: str, suite_id: str, started_at: str, host: dict[str, Any], spark: Any | None,
                workload: dict[str, Any], factor: dict[str, Any], repetitions: list[dict[str, Any]], warmups: list[dict[str, Any]],
                summary: dict[str, Any], notes: str, raw_paths: list[str], extra: dict[str, Any] | None = None,
                spark_conf: dict[str, str] | None = None) -> dict[str, Any]:
    doc = {"benchmark": benchmark, "run_id": run_id, "suite_run_id": suite_id, "git_commit": host.get("git_commit", "unknown"),
           "worktree_dirty": host.get("worktree_dirty", True), "git_note": "D-19: nothing is committed; the result belongs to HEAD plus the dirty worktree",
           "measured": True, "started_at": started_at, "finished_at": utc_now(), "machine": machine_info(host), "versions": versions(spark),
           "spark_conf": spark_conf if spark_conf is not None else (conf_snapshot(spark) if spark is not None else {}),
           "workload": workload, "factor": factor, "warmups": warmups, "repetitions": repetitions, "summary": summary, "units": UNITS,
           "notes": notes, "raw_paths": raw_paths,
           "host_resources": {"host_free_memory_mb": None, "services_stopped": host.get("services_stopped", []),
                              "note": "attached by scripts/tasks.py after the job from the resources JSON (host free memory before / min / after)"}}
    doc.update(extra or {})
    return doc


def write_result(doc: dict[str, Any], path: Path | None = None) -> Path:
    path = path or result_path(doc["benchmark"], doc["run_id"])
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(doc, indent=2, default=str) + "\n", encoding="utf-8")
    return path


def attach_host_resources(result: Path, resources: dict[str, Any]) -> None:
    """Wrapper-side: add the host free-memory samples (and peaks) of the job to its result file (code, not by hand)."""
    doc = json.loads(result.read_text(encoding="utf-8"))
    hr = doc.setdefault("host_resources", {})
    hr["host_free_memory_mb"] = resources.get("host_free_memory_mb")
    hr["docker_stats"] = resources.get("docker_stats")
    hr["disk_free_gib"] = resources.get("disk_free_gib")
    hr["driver_memory"] = resources.get("driver_memory")
    hr["resources_json"] = resources.get("path")
    result.write_text(json.dumps(doc, indent=2, default=str) + "\n", encoding="utf-8")


def measure(spark: Any, group: str, fn: Callable[[], Any], *, warmups: int = 1, reps: int = 5, deadline_s: float | None = None,
            collect_metrics: bool = True, hooks: Callable[[int], None] | None = None) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Run ``fn`` ``warmups`` + ``reps`` times, each under its own job group; returns (warmup rows, measured rows).

    A repetition that raises is recorded with ``error`` (an OOM is a result, not a crash). ``deadline_s`` stops starting new
    repetitions once the elapsed time since the call exceeds it (the row list is then shorter; the caller states it).
    """
    from adaptive_recommender.bench import spark_metrics

    sc = spark.sparkContext
    t_all = time.perf_counter()
    warm: list[dict[str, Any]] = []
    meas: list[dict[str, Any]] = []
    for i in range(warmups + reps):
        if deadline_s is not None and time.perf_counter() - t_all > deadline_s:
            break
        is_warm = i < warmups
        gid = f"{group}-{'w' if is_warm else 'm'}{i + 1}"
        sc.setJobGroup(gid, gid, interruptOnCancel=False)
        row: dict[str, Any] = {"i": i + 1 - (0 if is_warm else warmups), "group": gid}
        t0 = time.perf_counter()
        try:
            out = fn()
            row["runtime_s"] = round(time.perf_counter() - t0, 3)
            if isinstance(out, dict):
                row.update(out)
        except Exception as exc:  # noqa: BLE001 - record any failure of the measured query
            row["runtime_s"] = round(time.perf_counter() - t0, 3)
            row["error"] = f"{type(exc).__name__}: {str(exc)[:400]}"
        if collect_metrics:
            try:
                row.update(spark_metrics.collect(sc, gid))
            except Exception as exc:  # noqa: BLE001
                row["metrics_error"] = f"{type(exc).__name__}: {exc}"
        (warm if is_warm else meas).append(row)
        sc.setJobGroup("", "")
        if hooks:
            hooks(i)
    return warm, meas
