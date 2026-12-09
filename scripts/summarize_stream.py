"""Summarize one streaming run from its progress JSONL and latency Parquet (P5A-C2, P5A-C3, bounded-state evidence).

    python scripts/summarize_stream.py --run-id <run_id> [--out evidence/batch/stream-summary-<run_id>.json]

Per intent query: batches, steady-state micro-batch duration (median / p95 over batches with input, first batch excluded),
state rows (max, last, plateau check), rows dropped by the watermark, input rows; latency p50/p95/max
(``processed_time - max_ingest_time`` per updated window row: the freshest event of the row, not every event); number of
latency Parquet files. The state check ``bounded`` compares the last third of the run with its maximum: state rows are
bounded when the last value is not above 1.05 x the maximum seen in the run and the series stops growing at the end
(it plateaus or declines once window + watermark have passed).
"""

from __future__ import annotations

import argparse
import json
import statistics
from pathlib import Path
from typing import Any

from adaptive_recommender.streaming.progress import PROGRESS_DIR, read_progress

LATENCY_DIR = Path("data/generated/metrics/stream_latency")


def percentile(values: list[float], q: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    k = (len(ordered) - 1) * q
    lo, hi = int(k), min(int(k) + 1, len(ordered) - 1)
    return round(ordered[lo] + (ordered[hi] - ordered[lo]) * (k - lo), 1)


def state_trend(series: list[int]) -> dict[str, Any]:
    """Max, last and whether the series stopped growing: the last third never exceeds the earlier maximum by > 5 %."""
    if not series:
        return {"samples": 0}
    third = max(1, len(series) // 3)
    earlier, tail = series[:-third] or series[:1], series[-third:]
    plateau = max(tail) <= max(earlier) * 1.05 + 1
    return {"samples": len(series), "max": max(series), "last": series[-1], "max_in_last_third": max(tail),
            "max_before_last_third": max(earlier), "plateau_or_declining": bool(plateau)}


def summarize_progress_lines(lines: list[dict[str, Any]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for query in sorted({l.get("name") for l in lines if l.get("name")}):
        qs = [l for l in lines if l.get("name") == query]
        busy = [l for l in qs if (l.get("numInputRows") or 0) > 0]
        steady = [float(l["batchDurationMs"]) for l in busy[1:] if l.get("batchDurationMs") is not None]
        out[query] = {
            "progress_lines": len(qs), "batches_with_input": len(busy),
            "input_rows": sum(int(l.get("numInputRows") or 0) for l in qs),
            "batch_duration_ms_steady": {"n": len(steady), "median": percentile(steady, 0.5), "p95": percentile(steady, 0.95),
                                         "max": max(steady) if steady else None},
            "first_batch_duration_ms": busy[0].get("batchDurationMs") if busy else None,
            "state_rows_total": state_trend([int(l.get("stateRowsTotal") or 0) for l in qs]),
            "rows_dropped_by_watermark": sum(int(l.get("stateRowsDroppedByWatermark") or 0) for l in qs),
            "state_memory_bytes_max": max((int(l.get("stateMemoryBytes") or 0) for l in qs), default=0),
        }
    return out


def summarize_latency(run_dir: Path) -> dict[str, Any]:
    if not run_dir.is_dir():
        return {"files": 0}
    import pyarrow.dataset as ds

    files = sorted(run_dir.glob("*.parquet"))
    if not files:
        return {"files": 0}
    table = ds.dataset(str(run_dir), format="parquet").to_table(columns=["query", "batch_id", "latency_ms"])
    rows = table.to_pylist()
    result: dict[str, Any] = {"files": len(files), "rows": len(rows)}
    for query in sorted({r["query"] for r in rows}) + ["all"]:
        vals = [float(r["latency_ms"]) for r in rows if query == "all" or r["query"] == query]
        result[query] = {"rows": len(vals), "p50_ms": percentile(vals, 0.5), "p95_ms": percentile(vals, 0.95),
                         "max_ms": round(max(vals), 1) if vals else None,
                         "mean_ms": round(statistics.fmean(vals), 1) if vals else None}
    return result


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--run-id", required=True)
    p.add_argument("--out", default=None)
    args = p.parse_args(argv)
    lines = read_progress(PROGRESS_DIR / f"{args.run_id}.jsonl")
    summary = {"run_id": args.run_id, "progress_file": str(PROGRESS_DIR / f"{args.run_id}.jsonl"),
               "queries": summarize_progress_lines(lines), "latency": summarize_latency(LATENCY_DIR / args.run_id),
               "latency_note": "latency = processed_time - max_ingest_time of each updated window row (freshest event)",
               "iceberg_vectorization_enabled": "n/a (Iceberg is not read by the stream)"}
    out = Path(args.out or f"evidence/batch/stream-summary-{args.run_id}.json")
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(summary, indent=2))
    print(f"recorded: {out}")
    return 0 if lines else 1


if __name__ == "__main__":
    raise SystemExit(main())
