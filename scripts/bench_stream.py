#!/usr/bin/env python3
"""P7 B5 (streaming throughput / latency) and B7 (watermark) orchestrator - host side.

    python scripts/bench_stream.py b5 [--rates 1000,2500,5000,10000] [--independent 3] [--try-20k]
    python scripts/bench_stream.py b7 [--watermarks 2,5,10]

One *point* = clean start (`down` without -v, `up`), a stream with a NEW run_id (fresh checkpoint) and the chosen watermark on the FIXTURE
keyspace (D-25: the lake `session_intent_v2` is never filled), replay of the S10 November export, lag samples every 5 s, docker stats and
host free memory every 10 s. If host free memory falls below 1000 MB the point is aborted, the producer is killed, partial evidence is kept
and the script exits 3 (the implementer then writes a WAITING row). The §7.2 result file is built in the runner by
``adaptive_recommender.bench.stream_result`` from the meta file this script writes (D-32).
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import tasks as T  # noqa: E402

ROOT = T.ROOT
LOW_MB = 1000
WARMUP_S, WINDOW_S, N_WINDOWS = 30, 60, 3
META_DIR = ROOT / "data" / "generated" / "bench"
PROGRESS_DIR = ROOT / "data" / "generated" / "metrics" / "stream_progress"
LAG_DIR = ROOT / "data" / "generated" / "metrics" / "stream_lag"
MANIFEST_DIR = ROOT / "data" / "generated" / "manifests"
PRODUCER, LAGPROC, API = "p7-producer", "p7-lag", "p5-api"


def say(msg: str) -> None:
    print(f"[bench-stream {datetime.now(timezone.utc).strftime('%H:%M:%S')}] {msg}", flush=True)


def cql(stmt: str, timeout: int = 300) -> str:
    out = subprocess.run(["docker", "exec", "adaptive-recommender-cassandra", "cqlsh", f"--request-timeout={timeout}", "-e", stmt],
                         capture_output=True, text=True)
    return out.stdout + out.stderr


def replay_lines(path: Path) -> list[dict]:
    if not path.is_file():
        return []
    return [json.loads(l) for l in path.read_text(encoding="utf-8").splitlines() if l.strip()]


def last_replay_lag(run_id: str) -> int | None:
    p = LAG_DIR / f"{run_id}.jsonl"
    rows = [r for r in replay_lines(p) if r.get("query") == "session_intent_replay"]
    return rows[-1]["total_lag"] if rows else None


def run_point(*, bench: str, suite: str, series: str, factor: dict, rate: float | None, speedup: float | None, workers: int, limit: int,
              watermark_min: int, inject_late: float = 0.0, late_by: str = "7m", clicks: int = 0, click_after_s: float = 0.0,
              drain: bool = False, notes: str = "") -> dict:
    """Run one measured point. Returns {'run_id', 'ok', 'aborted'}."""
    run_id = T._timestamp()
    started = datetime.now(timezone.utc).isoformat()
    say(f"POINT {bench} {series} factor={factor} run_id={run_id} rate={rate} speedup={speedup} workers={workers} limit={limit} watermark={watermark_min} min")
    T.t_stream_stop(argparse.Namespace())
    T.run("bench-stream", T.compose("down"))  # never -v
    if T.t_up(argparse.Namespace(profile=None)) != 0:
        return {"run_id": run_id, "ok": False, "aborted": False}
    cql("TRUNCATE ecommerce_fixture.session_intent_v2")
    if T.t_stream_start(argparse.Namespace(keyspace="fixture", run_id=run_id, starting_offsets=None, watermark=f"{watermark_min} minutes")) != 0:
        return {"run_id": run_id, "ok": False, "aborted": False}
    progress = PROGRESS_DIR / f"{run_id}.jsonl"
    t_wait = time.monotonic()
    while time.monotonic() - t_wait < 240 and not any(l.get("name") == "session_intent_replay" for l in replay_lines(progress)):
        time.sleep(3)
    ready = any(l.get("name") == "session_intent_replay" for l in replay_lines(progress))
    say(f"stream ready={ready} after {time.monotonic() - t_wait:.0f} s")
    if not ready:
        T.t_stream_stop(argparse.Namespace())
        return {"run_id": run_id, "ok": False, "aborted": False}
    if clicks:
        subprocess.run(["docker", "rm", "-f", API], capture_output=True)
        T.run("bench-stream", T.compose("run", "-d", "--name", API, "-p", "8000:8000", "-e", "CASSANDRA_KEYSPACE=ecommerce_fixture",
                                         "-e", "API_PRODUCE_TO_KAFKA=true", T.RUNNER, "uvicorn", "api.main:app", "--host", "0.0.0.0", "--port", "8000"))
        time.sleep(15)

    abort, stop = threading.Event(), threading.Event()
    mem: list[dict] = []
    mem_before = T.host_free_memory_mb()
    mem.append({"t": datetime.now(timezone.utc).isoformat(), "mb": mem_before, "phase": "before"})

    def mem_loop() -> None:
        while not stop.wait(10.0):
            mb = T.host_free_memory_mb()
            mem.append({"t": datetime.now(timezone.utc).isoformat(), "mb": mb})
            if mb is not None and mb < LOW_MB and not abort.is_set():
                abort.set()
                say(f"ABORT: host free memory {mb} MB < {LOW_MB} MB -> killing the producer")
                subprocess.run(["docker", "kill", PRODUCER], capture_output=True)

    stats_path = T.EVIDENCE_BATCH / f"docker-stats-bench-{bench}-{run_id}.txt"
    t_mem = threading.Thread(target=mem_loop, daemon=True)
    t_stats = threading.Thread(target=T._sample_docker_stats, daemon=True, args=(stop, 10.0, 2.0, stats_path, f"{bench} {series} {run_id}"))
    t_mem.start()
    t_stats.start()
    total_s = WARMUP_S + WINDOW_S * N_WINDOWS
    lag_duration = int((limit / rate if rate else total_s + 400) + 200) if rate else 700
    subprocess.run(["docker", "rm", "-f", PRODUCER, LAGPROC], capture_output=True)
    lag = subprocess.Popen(T.compose("run", "--rm", "--name", LAGPROC, T.RUNNER, "python", "-m", "adaptive_recommender.streaming.lag",
                                     "--progress", f"data/generated/metrics/stream_progress/{run_id}.jsonl", "--interval", "5",
                                     "--duration", str(lag_duration), "--run-id", run_id),
                           stdout=open(ROOT / "evidence" / "logs" / f"bench-stream-lag-{run_id}.log", "w"), stderr=subprocess.STDOUT)
    pace = ["--rate", str(int(rate / workers))] if rate else ["--speedup", str(speedup)]  # the producer's --rate is PER WORKER
    late = ["--inject-late", str(inject_late), "--late-by", late_by] if inject_late else []
    producer_log = ROOT / "evidence" / "logs" / f"bench-stream-producer-{run_id}.log"
    t_started = datetime.now(timezone.utc)
    prod = subprocess.Popen(T.compose("run", "--rm", "--name", PRODUCER, T.RUNNER, "python", "-m", "adaptive_recommender.streaming.replay_producer",
                                      "--input", "data/generated/replay/S10", *pace, "--limit", str(limit), "--workers", str(workers),
                                      "--progress-jsonl", f"data/generated/metrics/stream_progress/{run_id}.jsonl", "--drops-wait", "20", *late),
                            stdout=open(producer_log, "w"), stderr=subprocess.STDOUT)
    clicks_json = None
    if clicks and not abort.is_set():
        wait = click_after_s - (datetime.now(timezone.utc) - t_started).total_seconds()
        t0 = time.monotonic()
        while time.monotonic() - t0 < max(0, wait) and not abort.is_set() and prod.poll() is None:
            time.sleep(1)
        if not abort.is_set() and prod.poll() is None:
            say("live clicks under load")
            T.run("bench-stream", T.in_runner("python", "scripts/live_under_replay.py", "--run-id", run_id, "--clicks", str(clicks), "--interval", "20",
                                              env=T.FIXTURE_ENV))
            clicks_json = f"evidence/commands/live-under-replay-{run_id}.json"
    code = prod.wait()
    producer_end = datetime.now(timezone.utc)
    say(f"producer exit {code}; elapsed {(producer_end - t_started).total_seconds():.0f} s")
    if drain and not abort.is_set():
        t1 = time.monotonic()
        zeros = 0
        while time.monotonic() - t1 < 240 and not abort.is_set():
            zeros = zeros + 1 if last_replay_lag(run_id) == 0 else 0
            if zeros >= 2:
                break
            time.sleep(5)
        time.sleep(6)
    elif not abort.is_set():
        time.sleep(15)
    cass_sum = None
    if drain and not abort.is_set():
        text = cql("SELECT sum(event_count) FROM ecommerce_fixture.session_intent_v2")
        nums = [int(x) for x in text.split() if x.isdigit()]
        cass_sum = nums[0] if nums else None
        say(f"SUM(event_count) in the fixture keyspace = {cass_sum}")
    stop.set()
    t_mem.join(timeout=30)
    t_stats.join(timeout=60)
    subprocess.run(["docker", "rm", "-f", LAGPROC, PRODUCER], capture_output=True)
    lag.wait(timeout=60)
    mem_after = T.host_free_memory_mb()
    vals = [m["mb"] for m in mem if m["mb"] is not None]
    from adaptive_recommender.common.docker_stats import peaks_from_file

    manifests = sorted([p for p in MANIFEST_DIR.glob("replay-*.json") if p.stat().st_mtime >= t_started.timestamp() - 5], key=lambda p: p.stat().st_mtime)
    meta = {"bench": "B5_streaming" if bench == "b5" else "B7_watermark", "run_id": run_id, "suite_id": suite, "series": series, "factor": factor,
            "started_at": started, "producer_start_utc": t_started.isoformat(), "producer_end_utc": producer_end.isoformat(),
            "warmup_s": WARMUP_S, "window_s": WINDOW_S, "windows": N_WINDOWS, "watermark_minutes": watermark_min,
            "rate_requested": rate, "speedup": speedup, "workers": workers, "limit": limit, "inject_late": inject_late, "late_by": late_by,
            "progress": f"data/generated/metrics/stream_progress/{run_id}.jsonl", "lag": f"data/generated/metrics/stream_lag/{run_id}.jsonl",
            "producer_manifest": manifests[-1].relative_to(ROOT).as_posix() if manifests else None,
            "docker_stats": stats_path.relative_to(ROOT).as_posix(), "docker_peaks": peaks_from_file(stats_path),
            "host_memory": {"before": mem_before, "min": min(vals) if vals else None, "after": mem_after, "samples": mem, "interval_s": 10, "low_threshold_mb": LOW_MB},
            "live_clicks": clicks_json, "cassandra_event_count_sum": cass_sum, "aborted": abort.is_set(), "notes": notes,
            "stream_args": {"keyspace": "ecommerce_fixture", "watermark": f"{watermark_min} minutes", "checkpoint_run": run_id}}
    META_DIR.mkdir(parents=True, exist_ok=True)
    meta_path = META_DIR / f"stream-meta-{run_id}.json"
    meta_path.write_text(json.dumps(meta, indent=2) + chr(10), encoding="utf-8")
    ok = False
    T.t_stream_stop(argparse.Namespace())  # stop first: no batch may still be writing latency Parquet while it is read
    if not abort.is_set():
        T.run("bench-stream", T.in_runner("python", "scripts/summarize_stream.py", "--run-id", run_id))
        ok = T.run("bench-stream", T.in_runner("python", "-m", "adaptive_recommender.bench.stream_result", "--meta", meta_path.relative_to(ROOT).as_posix())) == 0
    T.t_stream_stop(argparse.Namespace())
    subprocess.run(["docker", "rm", "-f", API], capture_output=True)
    say(f"POINT done run_id={run_id} ok={ok} aborted={abort.is_set()} host free before/min/after = {mem_before}/{min(vals) if vals else None}/{mem_after} MB")
    return {"run_id": run_id, "ok": ok, "aborted": abort.is_set(), "meta": meta_path.as_posix()}


def b5(args: argparse.Namespace) -> int:
    suite = args.suite or T._timestamp()
    T.write_bench_host_info(suite, ["(none: streaming stack runs)"])
    results: dict[str, dict] = {}
    rates = [int(r) for r in args.rates.split(",")]
    plan = [(r, "sweep", r == 2500) for r in rates]
    for rate, series, clicks in plan:
        extra = 75 if clicks else 0
        limit = int(rate * (WARMUP_S + WINDOW_S * N_WINDOWS + extra))
        res = run_point(bench="b5", suite=suite, series=series, factor={"name": "target_rate_events_per_s", "value": rate}, rate=rate, speedup=None,
                        workers=1 if rate <= 5000 else 2, limit=limit, watermark_min=10, clicks=3 if clicks else 0,
                        click_after_s=WARMUP_S + WINDOW_S * N_WINDOWS + 10, notes=f"B5 sweep point {rate}/s" + ("; 3 live clicks after the measured windows" if clicks else ""))
        results[f"sweep-{rate}"] = res
        if res["aborted"]:
            say("ABORTED on low host memory: stopping (write the WAITING row)")
            return 3
        if not res["ok"]:
            say(f"point {rate} failed; continuing")
    runs = [results.get("sweep-2500", {}).get("run_id") or args.first_run]
    for n in range(2, args.independent + 1):
        res = run_point(bench="b5", suite=suite, series=f"independent-2500-{n}", factor={"name": "target_rate_events_per_s", "value": 2500}, rate=2500,
                        speedup=None, workers=1, limit=int(2500 * (WARMUP_S + WINDOW_S * N_WINDOWS)), watermark_min=10,
                        notes=f"B5 independent run {n} at 2500/s (run-to-run spread, D-32)")
        if res["aborted"]:
            return 3
        runs.append(res["run_id"])
    top = results.get("sweep-10000", {})
    top_file = ROOT / "evidence/benchmarks/b5" / f"{top.get('run_id')}.json"
    if args.try_20k and top_file.is_file() and not json.loads(top_file.read_text(encoding="utf-8"))["summary"]["saturated"]:
        run_point(bench="b5", suite=suite, series="sweep", factor={"name": "target_rate_events_per_s", "value": 20000}, rate=20000, speedup=None, workers=3,
                  limit=20000 * (WARMUP_S + WINDOW_S * N_WINDOWS), watermark_min=10, notes="B5 20k: only because 10k was stable")
    ids = [r for r in runs if r]
    if len(ids) >= 3:
        T.run("bench-stream", T.in_runner("python", "-m", "adaptive_recommender.bench.stream_result", "--aggregate", "--suite", suite, "--runs", ",".join(ids), "--rate", "2500"))
    say(f"B5 suite {suite} done: {json.dumps({k: v.get('run_id') for k, v in results.items()})}")
    return 0


def b7(args: argparse.Namespace) -> int:
    suite = args.suite or T._timestamp()
    T.write_bench_host_info(suite, ["(none: streaming stack runs)"])
    for wm in [int(w) for w in args.watermarks.split(",")]:
        res = run_point(bench="b7", suite=suite, series="watermark", factor={"name": "watermark_minutes", "value": wm}, rate=None, speedup=args.speedup,
                        workers=1, limit=args.limit, watermark_min=wm, inject_late=0.02, late_by="7m", drain=True,
                        notes=f"B7: watermark {wm} min, --inject-late 0.02 --late-by 7m, speedup {args.speedup} (event time compressed), 1 producer worker")
        if res["aborted"]:
            return 3
    return 0


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = p.add_subparsers(dest="bench", required=True)
    a = sub.add_parser("b5")
    a.add_argument("--rates", default="1000,2500,5000,10000")
    a.add_argument("--independent", type=int, default=3)
    a.add_argument("--try-20k", action="store_true")
    a.add_argument("--first-run", default=None, help="run id of an already measured valid 2500/s sweep run to count as independent run 1")
    a.add_argument("--suite", default=None)
    b = sub.add_parser("b7")
    b.add_argument("--watermarks", default="2,5,10")
    b.add_argument("--speedup", type=float, default=30.0)
    b.add_argument("--limit", type=int, default=12000)
    b.add_argument("--suite", default=None)
    args = p.parse_args()
    return b5(args) if args.bench == "b5" else b7(args)


if __name__ == "__main__":
    raise SystemExit(main())
