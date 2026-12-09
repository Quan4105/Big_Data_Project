"""B5 / B7 result builder (runs in the spark-runner; reads files the host orchestrator wrote).

``scripts/bench_stream.py`` runs one streaming point (fresh checkpoint, fresh Kafka) and writes
``data/generated/bench/stream-meta-<run_id>.json``. This module turns that meta + the stream's progress JSONL, the lag samples, the
latency Parquet and the producer manifest into one §7.2 result file. Per D-32 the three consecutive 60 s measurement slices of
one run are ``windows`` (not independent repetitions); the independent-run aggregate (``--aggregate``) is the only streaming file
with ``repetitions``.

    python -m adaptive_recommender.bench.stream_result --meta data/generated/bench/stream-meta-<run_id>.json
    python -m adaptive_recommender.bench.stream_result --aggregate --suite <id> --runs <run_id>,<run_id>,<run_id>
"""

from __future__ import annotations

import argparse
import json
import statistics
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from adaptive_recommender.bench import harness

REPLAY_QUERY = "session_intent_replay"
LATENCY_DIR = Path("data/generated/metrics/stream_latency")
SATURATION_PROCESSED_RATIO = 0.95  # consumed < 95 % of produced ...
SATURATION_LAG_SLOPE_RATIO = 0.05  # ... and lag grows by > 5 % of the produced rate per second


def parse_ts(text: str) -> datetime:
    t = text.replace("Z", "+00:00")
    d = datetime.fromisoformat(t)
    return d if d.tzinfo else d.replace(tzinfo=timezone.utc)


def pct(values: list[float], q: float) -> float | None:
    return round(harness.percentile(values, q), 1) if values else None


def slope(points: list[tuple[float, float]]) -> float | None:
    """Least-squares slope (value per second) of ``(t_seconds, value)`` points; None with fewer than 2 distinct times."""
    if len(points) < 2:
        return None
    mt = statistics.fmean(t for t, _ in points)
    mv = statistics.fmean(v for _, v in points)
    den = sum((t - mt) ** 2 for t, _ in points)
    return None if den == 0 else round(sum((t - mt) * (v - mv) for t, v in points) / den, 3)


def window_bounds(t0: datetime, warmup_s: float, window_s: float, n: int) -> list[tuple[datetime, datetime]]:
    return [(t0 + timedelta(seconds=warmup_s + i * window_s), t0 + timedelta(seconds=warmup_s + (i + 1) * window_s)) for i in range(n)]


def build_windows(*, t0: datetime, warmup_s: float, window_s: float, n: int, progress: list[dict[str, Any]], latency: list[dict[str, Any]],
                  lag: list[dict[str, Any]], histogram: dict[str, int]) -> list[dict[str, Any]]:
    """Per-window metrics of the replay query. ``progress`` = its progress lines, ``latency`` = rows with ``batch_id`` / ``latency_ms``,
    ``lag`` = lag samples of the replay topic, ``histogram`` = producer events sent per second since the producer start."""
    out = []
    for i, (lo, hi) in enumerate(window_bounds(t0, warmup_s, window_s, n)):
        batches = [p for p in progress if p.get("timestamp") and lo <= parse_ts(p["timestamp"]) < hi]
        busy = [p for p in batches if (p.get("numInputRows") or 0) > 0]
        rows = sum(int(p.get("numInputRows") or 0) for p in batches)
        busy_s = sum(float(p.get("batchDurationMs") or 0) for p in busy) / 1000.0
        rel_lo, rel_hi = int(warmup_s + i * window_s), int(warmup_s + (i + 1) * window_s)
        produced = sum(int(histogram.get(str(s), 0)) for s in range(rel_lo, rel_hi))
        ids = {int(p["batchId"]) for p in busy}
        lats = [float(r["latency_ms"]) for r in latency if int(r["batch_id"]) in ids and r.get("latency_ms") is not None]
        lagpts = [((parse_ts(s["ts"]) - lo).total_seconds(), float(s["total_lag"])) for s in lag if lo <= parse_ts(s["ts"]) < hi]
        durs = [float(p["batchDurationMs"]) for p in busy if p.get("batchDurationMs") is not None]
        rate_p = produced / window_s
        rate_c = rows / window_s
        lag_slope = slope(lagpts)
        sat = bool(rate_p > 0 and rate_c < SATURATION_PROCESSED_RATIO * rate_p and lag_slope is not None
                   and lag_slope > SATURATION_LAG_SLOPE_RATIO * rate_p)
        out.append({"i": i + 1, "start": lo.isoformat(), "end": hi.isoformat(), "seconds": window_s, "batches": len(batches), "batches_with_input": len(busy),
                    "produced_rows_per_s": round(rate_p, 1), "input_rows_per_s": round(rate_c, 1),
                    "processed_rows_per_s": round(rows / busy_s, 1) if busy_s > 0 else None,
                    "lag_start": lagpts[0][1] if lagpts else None, "lag_end": lagpts[-1][1] if lagpts else None, "lag_slope_rows_per_s": lag_slope,
                    "latency_rows": len(lats), "latency_p50_ms": pct(lats, 0.5), "latency_p95_ms": pct(lats, 0.95), "latency_p99_ms": pct(lats, 0.99),
                    "batch_duration_p95_ms": pct(durs, 0.95), "batch_duration_median_ms": pct(durs, 0.5),
                    "state_rows_max": max((int(p.get("stateRowsTotal") or 0) for p in batches), default=0),
                    "state_memory_bytes_max": max((int(p.get("stateMemoryBytes") or 0) for p in batches), default=0),
                    "saturated": sat})
    return out


def med(windows: list[dict[str, Any]], key: str) -> float | None:
    vals = [w[key] for w in windows if isinstance(w.get(key), (int, float))]
    return round(statistics.median(vals), 3) if vals else None


def summarize_windows(windows: list[dict[str, Any]]) -> dict[str, Any]:
    s: dict[str, Any] = {}
    for k in ("produced_rows_per_s", "input_rows_per_s", "processed_rows_per_s", "lag_slope_rows_per_s", "latency_p50_ms", "latency_p95_ms",
              "latency_p99_ms", "batch_duration_p95_ms"):
        s[f"{k}_median"] = med(windows, k)
        vals = [w[k] for w in windows if isinstance(w.get(k), (int, float))]
        s[f"{k}_min"], s[f"{k}_max"] = (min(vals), max(vals)) if vals else (None, None)
    s["state_rows_max"] = max((w["state_rows_max"] for w in windows), default=0)
    s["state_memory_bytes_max"] = max((w["state_memory_bytes_max"] for w in windows), default=0)
    s["saturated_windows"] = sum(1 for w in windows if w["saturated"])
    s["saturated"] = bool(windows) and all(w["saturated"] for w in windows)  # sustained: every window
    s["window_kind"] = "consecutive windows of ONE run (same JVM / state / Kafka backlog): not independent repetitions (D-32)"
    return s


def reconcile_late(*, injected_ids: int, events_sent: int, spark_dropped: int, cassandra_event_count_sum: int | None) -> dict[str, Any]:
    """Late events: injected (producer manifest) vs dropped (Spark ``numRowsDroppedByWatermark``) vs accepted (state ``event_count`` total
    minus the original events). ``unaccounted`` = injected - dropped - accepted (0 when the three sources agree)."""
    out: dict[str, Any] = {"late_injected": injected_ids, "late_dropped": spark_dropped, "late_dropped_source": "sum of stateRowsDroppedByWatermark over the replay query's progress lines"}
    if cassandra_event_count_sum is not None:
        originals = events_sent - injected_ids
        out["late_accepted"] = cassandra_event_count_sum - originals
        out["cassandra_event_count_sum"] = cassandra_event_count_sum
        out["original_events_expected"] = originals
        out["late_unaccounted"] = injected_ids - spark_dropped - out["late_accepted"]
    return out


# ------------------------------------------------------------------ file IO
def read_jsonl(path: str | Path) -> list[dict[str, Any]]:
    p = Path(path)
    if not p.is_file():
        return []
    return [json.loads(l) for l in p.read_text(encoding="utf-8").splitlines() if l.strip()]


def read_latency(run_id: str) -> list[dict[str, Any]]:
    d = LATENCY_DIR / run_id
    if not d.is_dir():
        return []
    import pyarrow.dataset as ds

    t = ds.dataset(str(d), format="parquet").to_table(columns=["query", "batch_id", "latency_ms"])
    return [r for r in t.to_pylist() if r["query"] == REPLAY_QUERY]


def spark_conf_of(meta: dict[str, Any]) -> dict[str, str]:
    return {"spark.master": "local[4]", "spark.driver.memory": "3g", "spark.sql.shuffle.partitions": "4",
            "spark.sql.streaming.stateStore.providerClass": "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider",
            "trigger.processingTime": "2 seconds", "watermark": f"{meta['watermark_minutes']} minutes", "window": "30 minutes",
            "maxOffsetsPerTrigger": "200000", "kafka.replay.partitions": "6", "spark.sql.adaptive.enabled": "true",
            "spark.sql.iceberg.vectorization.enabled": "false"}  # the stream does not read Iceberg; the value applies to the lake jobs of this machine


def build(meta: dict[str, Any]) -> dict[str, Any]:
    run_id = meta["run_id"]
    progress = [p for p in read_jsonl(meta["progress"]) if p.get("name") == REPLAY_QUERY]
    lag = [s for s in read_jsonl(meta["lag"]) if s.get("query") == REPLAY_QUERY]
    manifest = json.loads(Path(meta["producer_manifest"]).read_text(encoding="utf-8")) if meta.get("producer_manifest") else {}
    t0 = parse_ts(manifest.get("started_at") or meta["producer_start_utc"])
    windows = build_windows(t0=t0, warmup_s=meta["warmup_s"], window_s=meta["window_s"], n=meta["windows"], progress=progress,
                            latency=read_latency(run_id), lag=lag, histogram=manifest.get("send_histogram_per_second") or {})
    summary = summarize_windows(windows)
    summary["achieved_producer_rate"] = manifest.get("achieved_rate_per_s")
    summary["events_sent"] = manifest.get("events_sent")
    summary["events_failed"] = manifest.get("events_failed")
    summary["state_rows_max_run"] = max((int(p.get("stateRowsTotal") or 0) for p in progress), default=0)
    summary["rows_dropped_by_watermark_run"] = sum(int(p.get("stateRowsDroppedByWatermark") or 0) for p in progress)
    extra: dict[str, Any] = {"window_definition": {"warmup_s": meta["warmup_s"], "window_s": meta["window_s"], "n": meta["windows"],
                                                     "t0_producer_start": t0.isoformat()},
                             "producer": {k: manifest.get(k) for k in ("mode", "rate", "speedup", "workers", "limit", "events_sent", "events_failed",
                                                                          "achieved_rate_per_s", "elapsed_seconds", "inject_late", "late_by", "late_injected")},
                             "series": meta.get("series"), "aborted": bool(meta.get("aborted")), "stream_args": meta.get("stream_args")}
    if meta.get("live_clicks"):
        lc = json.loads(Path(meta["live_clicks"]).read_text(encoding="utf-8"))
        extra["live_clicks"] = lc
        summary["click_to_state_s_max"] = lc.get("max_s")
        summary["click_to_state_s_mean"] = lc.get("mean_s")
    if manifest.get("inject_late"):
        rec = reconcile_late(injected_ids=int(manifest.get("late_injected") or 0), events_sent=int(manifest.get("events_sent") or 0),
                             spark_dropped=summary["rows_dropped_by_watermark_run"], cassandra_event_count_sum=meta.get("cassandra_event_count_sum"))
        extra["late_events"] = {**rec, "watermark_minutes": meta["watermark_minutes"], "late_by": manifest.get("late_by"),
                                "late_ids_file": manifest.get("late_ids_file"),
                                "note": "End of replay flushes copies still pending (last <= late_by of event time) early: they are less late than late_by."}
        summary.update({"late_injected": rec["late_injected"], "late_dropped": rec["late_dropped"], "late_accepted": rec.get("late_accepted"),
                        "late_unaccounted": rec.get("late_unaccounted"), "spark_rows_dropped_by_watermark": summary["rows_dropped_by_watermark_run"],
                        "latency_p95_ms": summary["latency_p95_ms_median"]})
    host = harness.read_host_info(meta["suite_id"])
    host_mem = meta["host_memory"]
    doc = harness.make_result(
        benchmark=meta["bench"], run_id=run_id, suite_id=meta["suite_id"], started_at=meta["started_at"], host=host, spark=None,
        workload={"dataset": "replay S10 November export (data/generated/replay/S10)", "sample": "S10", "month": 11, "events_sent": manifest.get("events_sent"),
                  "keyspace": "ecommerce_fixture", "replay_partitions": 6, "master": "local[4]", "trigger": "2 seconds", "state_store": "rocksdb",
                  "watermark": f"{meta['watermark_minutes']} minutes", "window": "30 minutes", "mode": manifest.get("mode")},
        factor=meta["factor"], repetitions=[], warmups=[], summary=summary, notes=meta.get("notes", ""),
        raw_paths=[meta["progress"], meta["lag"], str(LATENCY_DIR / run_id), meta.get("producer_manifest"), meta.get("docker_stats")],
        extra={"warmup": {"seconds": meta["warmup_s"], "note": "first 30 s after the producer starts are excluded from the windows"},
               "windows": windows, **extra}, spark_conf=spark_conf_of(meta))
    doc["host_resources"] = {"host_free_memory_mb": {"before": host_mem["before"], "min_sampled": host_mem["min"], "after": host_mem["after"],
                                                      "samples": host_mem.get("samples"), "interval_s": host_mem.get("interval_s"),
                                                      "note": "Windows free physical memory (P5-C2); stop below ~1000 MB"},
                             "docker_stats": meta.get("docker_peaks"), "services_stopped": [], "stack": "kafka, cassandra, hdfs, spark-stream (3g driver), producer"}
    return doc


def aggregate(suite: str, run_ids: list[str], rate: int) -> dict[str, Any]:
    """Three independent runs of one rate -> the file that carries ``repetitions`` (run-to-run spread)."""
    docs = [json.loads(harness.result_path("B5_streaming", r).read_text(encoding="utf-8")) for r in run_ids]
    reps = []
    for i, d in enumerate(docs, 1):
        s = d["summary"]
        reps.append({"i": i, "run_id": d["run_id"], "runtime_s": float(s.get("latency_p95_ms_median") or 0) / 1000.0,
                     "latency_p50_ms": s.get("latency_p50_ms_median"), "latency_p95_ms": s.get("latency_p95_ms_median"),
                     "latency_p99_ms": s.get("latency_p99_ms_median"), "processed_rows_per_s": s.get("processed_rows_per_s_median"),
                     "input_rows_per_s": s.get("input_rows_per_s_median"), "lag_slope_rows_per_s": s.get("lag_slope_rows_per_s_median"),
                     "batch_duration_p95_ms": s.get("batch_duration_p95_ms_median"), "state_rows_max": s.get("state_rows_max"), "saturated": s.get("saturated")})
    spread = {k: harness.spread([r[k] for r in reps if isinstance(r.get(k), (int, float))]) for k in
              ("latency_p50_ms", "latency_p95_ms", "latency_p99_ms", "processed_rows_per_s", "input_rows_per_s", "batch_duration_p95_ms")}
    first = docs[0]
    doc = dict(first)
    doc.update({"run_id": f"{suite}-independent-{rate}", "series": "independent_runs", "repetitions": reps, "warmups": [], "windows": None,
                "summary": {"independent_runs": len(reps), "spread": spread, "run_ids": run_ids,
                            "latency_p95_ms_median": spread["latency_p95_ms"].get("median"), "note": "each repetition = one independent run (fresh checkpoint, fresh Kafka): value = median of its 3 windows"},
                "notes": f"Run-to-run spread at {rate} events/s: 3 independent runs, each with its own `down`/`up`, fresh checkpoint and fresh Kafka topic (D-32). "
                         "runtime_s of a repetition is its p95 latency in seconds (kept so the generic runtime summary works)."})
    doc["warmup"] = {"seconds": first["warmup"]["seconds"]}
    # the aggregate covers all runs: time span of all, host memory = first 'before', lowest minimum, last 'after'; per-run values kept
    doc["started_at"] = min(d["started_at"] for d in docs)
    doc["finished_at"] = max(d["finished_at"] for d in docs)
    hr = json.loads(json.dumps(first["host_resources"]))
    mems = [d["host_resources"]["host_free_memory_mb"] for d in docs]
    hr["host_free_memory_mb"] = {"before": mems[0]["before"], "min_sampled": min(m["min_sampled"] for m in mems), "after": mems[-1]["after"],
                                 "per_run": [{"run_id": d["run_id"], "before": m["before"], "min_sampled": m["min_sampled"], "after": m["after"]} for d, m in zip(docs, mems)],
                                 "note": "aggregate of the 3 independent runs; samples are in the individual run files"}
    doc["host_resources"] = hr
    return doc


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--meta", default=None)
    p.add_argument("--aggregate", action="store_true")
    p.add_argument("--suite", default=None)
    p.add_argument("--runs", default=None)
    p.add_argument("--rate", type=int, default=2500)
    args = p.parse_args(argv)
    if args.aggregate:
        doc = aggregate(args.suite, args.runs.split(","), args.rate)
        path = harness.result_path("B5_streaming", doc["run_id"])
        harness.write_result(doc, path)
        print(f"wrote {path}")
        return 0
    meta = json.loads(Path(args.meta).read_text(encoding="utf-8"))
    doc = build(meta)
    path = harness.write_result(doc)
    errs = harness.validate_result(doc)
    print(f"wrote {path}; validation: {errs or 'OK'}")
    return 0 if not errs else 3


if __name__ == "__main__":
    raise SystemExit(main())
