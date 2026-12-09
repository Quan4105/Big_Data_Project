"""Generate ``evidence/benchmarks/SUMMARY.md`` from the result JSON files only (never by hand).

    python -m adaptive_recommender.bench.summarize [--root evidence/benchmarks]

Every table cell is computed from ``repetitions`` / ``summary`` of a result file; each file is validated against the §7.1 /
§7.2 rules and the verdict is part of the output. B4 and B6 are listed as not run (D-18).
"""

from __future__ import annotations

import argparse
import json
import statistics
from pathlib import Path
from typing import Any, Callable

from adaptive_recommender.bench import harness

ORDER = ("b1", "b2", "b3", "b5", "b7")
TITLES = {"b1": "B1 Storage format and pruning", "b2": "B2 Join strategies", "b3": "B3 Cache / persist",
          "b5": "B5 Streaming throughput and latency", "b7": "B7 Watermark (late events)"}
NOT_RUN = {"b4": "B4 Skew and AQE: CUT (D-18), not run.", "b6": "B6 Scaling: CUT (D-18), not run."}


def rep_median(doc: dict[str, Any], key: str) -> float | None:
    vals = [r[key] for r in doc["repetitions"] if isinstance(r.get(key), (int, float)) and not r.get("error")]
    return round(statistics.median(vals), 4) if vals else None


def fmt(v: Any, nd: int = 2) -> str:
    if v is None:
        return "-"
    if isinstance(v, float):
        return f"{v:,.{nd}f}"
    if isinstance(v, int):
        return f"{v:,}"
    return str(v)


def mib(v: float | None) -> str:
    return "-" if v is None else f"{v / 1024 ** 2:,.1f}"


def col_runtime(d: dict[str, Any]) -> list[str]:
    s = d["summary"]
    return [fmt(s.get("runtime_s_median")), f"{fmt(s.get('runtime_s_min'))}-{fmt(s.get('runtime_s_max'))}"]


def scan_files(d: dict[str, Any]) -> str:
    """Files read (and skipped, for Iceberg) by the scan of the first measured repetition."""
    for r in d["repetitions"]:
        sm = r.get("scan_metrics") or {}
        for k in ("number of files read", "number of result data files", "resultDataFiles"):
            if k in sm:
                skipped = sm.get("number of skipped data files", sm.get("skippedDataFiles"))
                return f"{fmt(int(sm[k]))}" + (f" (skipped {fmt(int(skipped))})" if skipped is not None else "")
    return "-"


def scan_rows(d: dict[str, Any]) -> str:
    for r in d["repetitions"]:
        sm = r.get("scan_metrics") or {}
        if "number of output rows" in sm:
            return fmt(int(sm["number of output rows"]))
    return "-"


def b1_rows(docs: list[dict[str, Any]]) -> tuple[list[str], list[list[str]]]:
    head = ["query", "format", "median s", "min-max s", "input MiB", "files scanned", "scan output rows", "tasks", "reps"]
    rows = [[d["workload"].get("query", "?"), str(d["factor"]["value"]), *col_runtime(d), mib(rep_median(d, "input_bytes")), scan_files(d), scan_rows(d),
             fmt(int(rep_median(d, "tasks") or 0)), str(len(d["repetitions"]))] for d in docs]
    return head, rows


def b2_rows(docs: list[dict[str, Any]]) -> tuple[list[str], list[list[str]]]:
    head = ["dimension", "requested", "executed join", "median s", "min-max s", "shuffle read MiB", "shuffle write MiB", "max task s", "spill MiB"]
    rows = [[d["workload"].get("dimension", "?"), str(d["factor"]["value"]), ",".join(d.get("physical_plan", {}).get("join_strategies", [])) or "-",
             *col_runtime(d), mib(rep_median(d, "shuffle_read_bytes")), mib(rep_median(d, "shuffle_write_bytes")),
             fmt(rep_median(d, "max_task_s")), mib(rep_median(d, "spill_bytes"))] for d in docs]
    return head, rows


def b3_rows(docs: list[dict[str, Any]]) -> tuple[list[str], list[list[str]]]:
    head = ["storage", "first action s", "later 2 actions s", "cycle median s", "storage memory MiB", "storage disk MiB", "cached partitions"]
    rows = [[str(d["factor"]["value"]), fmt(d["summary"].get("first_action_s_median")), fmt(d["summary"].get("later_actions_s_median")),
             fmt(d["summary"].get("runtime_s_median")), mib(rep_median(d, "storage_memory_bytes")), mib(rep_median(d, "storage_disk_bytes")),
             fmt(int(rep_median(d, "cached_partitions") or 0))] for d in docs]
    return head, rows


def host_min(d: dict[str, Any]) -> str:
    hm = (d.get("host_resources") or {}).get("host_free_memory_mb") or {}
    return f"{fmt(hm.get('before'))} / {fmt(hm.get('min_sampled'))} / {fmt(hm.get('after'))}"


def b5_rows(docs: list[dict[str, Any]]) -> tuple[list[str], list[list[str]]]:
    head = ["target rate/s", "achieved producer rate/s", "consumed rows/s (median of 3 windows)", "stream capacity rows/s (rows / busy time)", "lag slope rows/s",
            "p50 ms", "p95 ms", "p99 ms", "batch p95 ms", "state rows max", "saturated windows", "host free MB before / min / after"]
    rows = []
    for d in sorted((x for x in docs if x.get("series") == "sweep"), key=lambda x: float(x["factor"]["value"])):
        s = d["summary"]
        rows.append([fmt(d["factor"]["value"]), fmt(s.get("achieved_producer_rate")), fmt(s.get("input_rows_per_s_median")),
                     fmt(s.get("processed_rows_per_s_median")), fmt(s.get("lag_slope_rows_per_s_median")), fmt(s.get("latency_p50_ms_median")),
                     fmt(s.get("latency_p95_ms_median")), fmt(s.get("latency_p99_ms_median")), fmt(s.get("batch_duration_p95_ms_median")),
                     fmt(s.get("state_rows_max")), f"{s.get('saturated_windows')}/3 ({'SATURATED' if s.get('saturated') else 'not saturated'})", host_min(d)])
    return head, rows


def b5_extra(docs: list[dict[str, Any]]) -> list[tuple[str, list[str], list[list[str]]]]:
    out = []
    agg = [d for d in docs if d.get("series") == "independent_runs"]
    if agg:
        a = sorted(agg, key=lambda d: d["started_at"])[-1]
        head = ["independent run", "run id", "p50 ms", "p95 ms", "p99 ms", "consumed rows/s", "batch p95 ms", "lag slope rows/s", "state rows max"]
        rows = [[str(r["i"]), r["run_id"], fmt(r["latency_p50_ms"]), fmt(r["latency_p95_ms"]), fmt(r["latency_p99_ms"]), fmt(r["input_rows_per_s"]),
                 fmt(r["batch_duration_p95_ms"]), fmt(r["lag_slope_rows_per_s"]), fmt(r["state_rows_max"])] for r in a["repetitions"]]
        sp = a["summary"]["spread"]
        rows.append(["median (min-max)", "-"] + [f"{fmt(sp[k].get('median'))} ({fmt(sp[k].get('min'))}-{fmt(sp[k].get('max'))})" for k in
                                                ("latency_p50_ms", "latency_p95_ms", "latency_p99_ms", "input_rows_per_s", "batch_duration_p95_ms")] + ["-", "-"])
        keys = ("latency_p50_ms", "latency_p95_ms", "latency_p99_ms", "input_rows_per_s", "batch_duration_p95_ms")
        for lab in ("min", "max", "stdev"):
            rows.append([lab, "-"] + [fmt(sp[k].get(lab)) for k in keys] + ["-", "-"])
        out.append((f"Run-to-run spread at 2,500 events/s: 3 INDEPENDENT runs (fresh checkpoint and fresh Kafka each; D-32). Run 1 = the sweep point `{a['summary']['run_ids'][0]}`; "
                    "runs 2 and 3 are separate runs. Each value is the median of that run's three 60 s windows; the spread rows are across the 3 runs, not across windows", head, rows))
    clicks = [d for d in docs if d.get("live_clicks") and d.get("series") == "sweep"]
    if clicks:
        d = sorted(clicks, key=lambda x: x["started_at"])[-1]
        lc = d["live_clicks"]
        out.append((f"Live click -> state under replay load (rate {d['factor']['value']}/s, run {d['run_id']}, via the real API, fixture keyspace)",
                    ["click", "found", "click -> state s", "route"], [[str(c["click"]), str(c["found"]), fmt(c["click_to_state_s"]), str(c.get("route"))] for c in lc["clicks"]]
                    + [["max / mean", str(lc["all_found"]), f"{fmt(lc.get('max_s'))} / {fmt(lc.get('mean_s'))}", "within 15 s: " + str(lc.get("within_ui_limit_15s"))]]))
    return out


def b7_rows(docs: list[dict[str, Any]]) -> tuple[list[str], list[list[str]]]:
    head = ["watermark", "late injected (manifest)", "late dropped (Spark counter)", "late accepted (state event_count)", "unaccounted", "state rows max", "state MiB max", "p95 ms", "host free MB before / min / after"]
    rows = []
    for d in sorted(docs, key=lambda x: float(x["factor"]["value"])):
        s = d["summary"]
        rows.append([f"{fmt(d['factor']['value'], 0)} min", fmt(s.get("late_injected")), fmt(s.get("late_dropped")), fmt(s.get("late_accepted")),
                     fmt(s.get("late_unaccounted")), fmt(s.get("state_rows_max_run")), mib(s.get("state_memory_bytes_max")), fmt(s.get("latency_p95_ms")), host_min(d)])
    return head, rows


RENDER: dict[str, Callable[[list[dict[str, Any]]], tuple[list[str], list[list[str]]]]] = {
    "b1": b1_rows, "b2": b2_rows, "b3": b3_rows, "b5": b5_rows, "b7": b7_rows}


def table(head: list[str], rows: list[list[str]]) -> list[str]:
    return ["| " + " | ".join(head) + " |", "|" + "---|" * len(head), *["| " + " | ".join(r) + " |" for r in rows]]


def load(root: Path) -> dict[str, list[tuple[Path, dict[str, Any]]]]:
    out: dict[str, list[tuple[Path, dict[str, Any]]]] = {}
    for p in sorted(root.glob("b*/*.json")):
        try:
            out.setdefault(p.parent.name, []).append((p, json.loads(p.read_text(encoding="utf-8"))))
        except json.JSONDecodeError:
            out.setdefault(p.parent.name, []).append((p, {"_unreadable": True}))
    return out


def render(root: Path) -> str:
    data = load(root)
    lines = ["# Benchmark summary (generated by `tasks.py summarize-bench` from the result JSON files; do not edit by hand)", "",
             "Protocol: plan2 §7.1 (fixed workload, one factor, >= 1 warm-up + >= 3 measured repetitions, median and spread). "
             "Single physical machine (Windows host, Docker Desktop); `spark.sql.iceberg.vectorization.enabled=false` in every Spark run. "
             "Each file below was validated against §7.2 (`harness.validate_result`).", ""]
    for bench in ORDER:
        entries = data.get(bench, [])
        lines += [f"## {TITLES[bench]}", ""]
        if not entries:
            lines += ["No result file.", ""]
            continue
        valid = [(p, d) for p, d in entries if not d.get("_unreadable") and not harness.validate_result(d)]
        # newest suite only per (factor, query/dimension) so a re-run supersedes an older file of the same variant
        latest: dict[tuple, dict[str, Any]] = {}
        for p, d in valid:
            key = (str(d["factor"]["value"]), d["workload"].get("query", ""), d["workload"].get("dimension", ""), d.get("benchmark"), d.get("series", ""))
            if key not in latest or d["started_at"] > latest[key]["started_at"]:
                latest[key] = d
        docs = sorted(latest.values(), key=lambda d: (d["workload"].get("query", ""), d["workload"].get("dimension", ""), d["started_at"]))
        head, rows = RENDER[bench](docs)
        lines += table(head, rows) + [""]
        if bench == "b5":
            lines += ["Each row is ONE run of 180 s after a 30 s warm-up, cut into three consecutive 60 s windows (D-32); the windows are not independent repetitions.", ""]
            for title, h, r in b5_extra(docs):
                lines += [f"**{title}**", ""] + table(h, r) + [""]
            lines += ["- **Which 2.5k run is the sweep point:** the newest valid sweep file (`20261201T134219Z`, the same run as independent run 1; it also carries the live clicks). "
                      "The earlier 2.5k run `20261201T120716Z` is kept as evidence but superseded in this table.",
                      "- **Rates measured: 1,000 and 2,500 events/s only (D-33).** 5k/10k were not measured on this 16 GB host (the 5k attempt `20261201T124411Z` was aborted at 939 MB host free). "
                      "Capacity bound comes from the P5 saturation run `20261201T054115Z` (offered 5k/s, sustained about 4.5k/s, lag peak 224,313), not from this sweep. "
                      "No point here is saturated, so this sweep does not locate the saturation rate.",
                      "- **Latency is dominated by batch duration, not by the input rate:** batch duration p95 is about 9-12 s against a 2 s trigger, so each micro-batch finishes long after "
                      "the trigger and event -> state latency tracks that duration (p95 about 9-11 s). Between 1k and 2.5k events/s latency rises only moderately because the batch duration rises moderately.", ""]
        if bench == "b7":
            lines += ["Each row is ONE run (one producer worker, event time compressed 30x, `--inject-late 0.02 --late-by 7m`); the late-event counts are whole-run totals.", "",
                      "Reading: injected = accepted + dropped in all three runs (unaccounted 0). The stream aggregates per 30-min window; Spark drops a late row only when its window END is already <= the watermark "
                      "(the window is closed), not when the row's own event time is behind the watermark. A 7-min-late event whose window is still open is accepted, so the dropped share depends on where the event "
                      "falls in its window and on the micro-batch watermark lag. Reviewer check (REVIEW-P7-1): predicted drops for a watermark lag of 0-3 min are 42 to 19 (2 min), 19 to 0 (5 min), 0 (10 min); measured 42 / 0 / 0. "
                      "Single run per watermark (D-32), so no spread is claimed.", ""]
        first = docs[0] if docs else None
        if first:
            lines += [f"Commit `{first['git_commit'][:12]}` (worktree dirty: {first['worktree_dirty']}); workload: {first['workload'].get('dataset')}; "
                      f"spark {first['versions'].get('spark')}.", ""]
        lines += ["Files: " + ", ".join(f"`{p.as_posix()}` ({'valid' if (p, d) in valid else 'INVALID: ' + '; '.join(harness.validate_result(d)) if not d.get('_unreadable') else 'unreadable'})" for p, d in entries), ""]
        notes = sorted({d.get("notes", "") for d in docs if d.get("notes") and bench not in ("b5", "b7")})
        if bench == "b3":
            notes.append("In PySpark `StorageLevel.MEMORY_AND_DISK` is the serialized level (`deserialized=False`) while `DataFrame.cache()` uses the deserialized MEMORY_AND_DISK; "
                         "that is why `cache` holds 59.9 MiB and `memory_and_disk` 28.8 MiB for the same 30 partitions (REVIEW-P7A).")
        lines += [f"- {n}" for n in notes] + ([""] if notes else [])
    lines += ["## Not run", ""] + [f"- {t}" for t in NOT_RUN.values()] + [""]
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--root", default=str(harness.BENCH_DIR))
    args = p.parse_args(argv)
    root = Path(args.root)
    text = render(root)
    root.mkdir(parents=True, exist_ok=True)
    out = root / "SUMMARY.md"
    out.write_text(text, encoding="utf-8", newline="\n")
    print(f"written {out} ({len(text.splitlines())} lines)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
