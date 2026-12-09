"""Per-query Spark metrics from the driver's REST API (P7 harness, plan2 §5 P7).

Every measured query runs under its own ``sc.setJobGroup``; after it finishes the jobs of that group are looked up on
``http://<driver>:4040/api/v1/applications/<id>``, their (non-skipped) stages are summed (input / shuffle read / shuffle
write / spill / tasks) and the per-task executor run time (median and max) comes from ``taskSummary``. SQL scan metrics
(files read, Iceberg manifest/data-file counts) come from ``/sql`` for the executions that ran those jobs.

``aggregate_group`` is pure (dicts in, dict out) so it is unit-tested without Spark.
"""

from __future__ import annotations

import json
import re
import time
import urllib.request
from typing import Any

SCAN_NAME = re.compile(r"scan", re.IGNORECASE)
NUMBER = re.compile(r"^-?[\d,]+(\.\d+)?$")


def _num(value: Any) -> float | None:
    """A SQL metric value ('1,234', '12') as a number; sized/timed strings ('total (min, med, max)...') -> None."""
    if isinstance(value, (int, float)):
        return float(value)
    text = str(value).strip()
    return float(text.replace(",", "")) if NUMBER.match(text) else None


def aggregate_group(jobs: list[dict[str, Any]], stages: list[dict[str, Any]], task_summaries: dict[tuple[int, int], dict[str, Any]],
                    sql_executions: list[dict[str, Any]], group: str) -> dict[str, Any]:
    """Sum the stage metrics of one job group.

    ``jobs`` / ``stages`` are the REST lists, ``task_summaries[(stageId, attemptId)]`` the ``taskSummary`` payload
    (``executorRunTime`` = [q0.5, q1.0] in ms), ``sql_executions`` the ``/sql?details=true`` list.
    """
    mine = [j for j in jobs if j.get("jobGroup") == group]
    job_ids = {int(j["jobId"]) for j in mine}
    stage_ids = {int(s) for j in mine for s in j.get("stageIds", [])}
    used = [s for s in stages if int(s["stageId"]) in stage_ids and s.get("status") == "COMPLETE"]  # SKIPPED stages did no work
    max_task = 0.0
    medians: list[float] = []
    for s in used:
        summ = task_summaries.get((int(s["stageId"]), int(s.get("attemptId", 0))))
        if summ and summ.get("executorRunTime"):
            rt = summ["executorRunTime"]
            medians.append(float(rt[0]) / 1000.0)
            max_task = max(max_task, float(rt[-1]) / 1000.0)
    scan: dict[str, float] = {}
    scan_raw: list[dict[str, str]] = []
    for ex in sql_executions:
        ids = {int(i) for i in (ex.get("successJobIds") or []) + (ex.get("runningJobIds") or []) + (ex.get("failedJobIds") or [])}
        if not ids & job_ids:
            continue
        for node in ex.get("nodes", []):
            if not SCAN_NAME.search(str(node.get("nodeName", ""))):
                continue
            row = {"node": str(node["nodeName"])}
            for m in node.get("metrics", []):
                row[m["name"]] = str(m["value"])
                val = _num(m["value"])
                if val is not None:
                    scan[m["name"]] = scan.get(m["name"], 0.0) + val
            scan_raw.append(row)
    return {
        "jobs": len(mine), "stages": len(used), "tasks": sum(int(s.get("numTasks", 0)) for s in used),
        "input_bytes": sum(int(s.get("inputBytes", 0)) for s in used),
        "shuffle_read_bytes": sum(int(s.get("shuffleReadBytes", 0)) for s in used),
        "shuffle_write_bytes": sum(int(s.get("shuffleWriteBytes", 0)) for s in used),
        "spill_bytes": sum(int(s.get("diskBytesSpilled", 0)) for s in used),
        "memory_spill_bytes": sum(int(s.get("memoryBytesSpilled", 0)) for s in used),
        "max_task_s": round(max_task, 3), "median_task_s": round(sorted(medians)[len(medians) // 2], 3) if medians else 0.0,
        "scan_metrics": {k: (int(v) if float(v).is_integer() else v) for k, v in sorted(scan.items())},
        "scan_nodes": scan_raw,
    }


class RestClient:
    """The driver's REST API (``spark.ui.enabled`` must be true)."""

    def __init__(self, sc: Any) -> None:
        self.base = f"{sc.uiWebUrl.rstrip('/')}/api/v1/applications/{sc.applicationId}"

    def get(self, path: str) -> Any:
        with urllib.request.urlopen(f"{self.base}/{path}", timeout=30) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def storage_rdds(self) -> list[dict[str, Any]]:
        return self.get("storage/rdd")


def collect(sc: Any, group: str, settle_s: float = 8.0) -> dict[str, Any]:
    """Metrics of the jobs run under ``group``. Waits until the listener bus has published every job of the group as finished."""
    rest = RestClient(sc)
    deadline = time.monotonic() + settle_s
    while True:
        jobs = rest.get("jobs")
        mine = [j for j in jobs if j.get("jobGroup") == group]
        if mine and all(j.get("status") != "RUNNING" for j in mine):
            break
        if time.monotonic() > deadline:
            break
        time.sleep(0.25)
    stages = rest.get("stages")
    stage_ids = {int(s) for j in mine for s in j.get("stageIds", [])}
    summaries: dict[tuple[int, int], dict[str, Any]] = {}
    for s in stages:
        if int(s["stageId"]) in stage_ids and s.get("status") == "COMPLETE":
            try:
                summaries[(int(s["stageId"]), int(s.get("attemptId", 0)))] = rest.get(
                    f"stages/{s['stageId']}/{s.get('attemptId', 0)}/taskSummary?quantiles=0.5,1.0")
            except Exception:  # a stage without tasks has no summary
                pass
    sql = rest.get("sql?details=true&planDescription=false&length=200")
    return aggregate_group(jobs, stages, summaries, sql, group)
