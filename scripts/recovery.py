#!/usr/bin/env python3
"""P8 recovery and fault tests R1-R5 - host-side orchestrator (docker control, timing, evidence).

    python scripts/recovery.py r1 [--events 500000] [--max-offsets 50000]
    python scripts/recovery.py r2 | r3 | r4 | r5

Every test starts from a clean stack (`down` WITHOUT -v, `up`), uses the FIXTURE keyspace only (D-25), a new stream run id (fresh
checkpoint) and writes `evidence/recovery/<name>-<run_id>.json` + `.md`. Ground truth and comparison run in the runner
(`adaptive_recommender.recovery.compare`). Host free memory is sampled every 10 s; below 1000 MB the test is aborted and the
partial evidence is kept (exit 3: write the WAITING row). Wording follows R12: the tests show what was measured, not guarantees.
"""

from __future__ import annotations

import argparse
import json
import os
import statistics
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))
import tasks as T  # noqa: E402

ROOT = T.ROOT
OUT = ROOT / "evidence" / "recovery"
PROGRESS_DIR = ROOT / "data" / "generated" / "metrics" / "stream_progress"
LAG_DIR = ROOT / "data" / "generated" / "metrics" / "stream_lag"
STREAM_CONTAINER, KAFKA, CASSANDRA = "codebase-spark-stream-1", "adaptive-recommender-kafka", "adaptive-recommender-cassandra"
PRODUCER, LAGPROC, API = "p8-producer", "p8-lag", "p8-api"
LOW_MB = 1000
API_URL = "http://localhost:8000"


def now() -> datetime:
    return datetime.now(timezone.utc)


def iso(t: datetime | None = None) -> str:
    return (t or now()).isoformat()


def say(msg: str) -> None:
    print(f"[recovery {now().strftime('%H:%M:%S')}] {msg}", flush=True)


def parse_ts(text: str) -> datetime:
    return datetime.fromisoformat(str(text).replace("Z", "+00:00"))


def docker(*args: str, check: bool = False) -> subprocess.CompletedProcess:
    return subprocess.run(["docker", *args], capture_output=True, text=True, check=check)


def cql(stmt: str) -> str:
    out = subprocess.run(["docker", "exec", CASSANDRA, "cqlsh", "--request-timeout=300", "-e", stmt], capture_output=True, text=True)
    return out.stdout + out.stderr


def jsonl(path: Path) -> list[dict]:
    if not path.is_file():
        return []
    return [json.loads(l) for l in path.read_text(encoding="utf-8").splitlines() if l.strip()]


def git_info() -> dict[str, Any]:
    def g(*a: str) -> str:
        return subprocess.run(["git", *a], capture_output=True, text=True, cwd=ROOT).stdout.strip()

    return {"git_commit": g("rev-parse", "HEAD"), "worktree_dirty": bool(g("status", "--porcelain")),
            "note": "D-19: nothing is committed; the result belongs to HEAD plus the dirty worktree"}


class Aborted(Exception):
    """Host free memory fell below the stop line: every wait loop ends and the test is finished as ABORTED (P8-C1)."""


CURRENT: "Test | None" = None
ABORT_VERDICT = f"ABORTED (host free memory < {LOW_MB} MB)"


class Test:
    """Timeline + host memory guard + evidence writer of one recovery test."""

    def __init__(self, name: str, description: str) -> None:
        global CURRENT
        CURRENT = self
        self.name, self.description = name, description
        self.run_id = T._timestamp()
        self.started = iso()
        self.timeline: list[dict] = []
        self.mem: list[dict] = [{"t": iso(), "mb": T.host_free_memory_mb(), "phase": "before"}]
        self.abort = threading.Event()
        self.stop = threading.Event()
        self.kill_on_abort: list[str] = []
        self.th = threading.Thread(target=self._mem_loop, daemon=True)
        self.th.start()
        OUT.mkdir(parents=True, exist_ok=True)

    def _mem_loop(self) -> None:
        while not self.stop.wait(10.0):
            mb = T.host_free_memory_mb()
            self.mem.append({"t": iso(), "mb": mb})
            if mb is not None and mb < LOW_MB and not self.abort.is_set():
                self.abort.set()
                say(f"ABORT: host free memory {mb} MB < {LOW_MB} MB")
                for c in self.kill_on_abort:
                    docker("kill", c)

    def check(self) -> None:
        """Call after every wait: raises ``Aborted`` once the memory guard has fired."""
        if self.abort.is_set():
            raise Aborted()

    def abort_finish(self) -> int:
        """Clean up and write the partial evidence as ABORTED (no comparison, no results); exit code 3 = write the WAITING row."""
        for c in (PRODUCER, LAGPROC, API):
            docker("rm", "-f", c)
        T.t_stream_stop(argparse.Namespace())
        self.finish({}, "-", ABORT_VERDICT, ["Partial evidence only: the host ran low on memory, the test was stopped; this is NOT a mismatch and NOT a result."])
        return 3

    def mark(self, what: str, **extra: Any) -> datetime:
        self.check()
        t = now()
        self.timeline.append({"t": iso(t), "event": what, **extra})
        say(what + (f" {extra}" if extra else ""))
        return t

    def finish(self, results: dict[str, Any], claim: str, verdict: str, notes: list[str]) -> dict:
        self.stop.set()
        self.th.join(timeout=15)
        vals = [m["mb"] for m in self.mem if m["mb"] is not None]
        doc = {"test": self.name, "run_id": self.run_id, "description": self.description, "started_at": self.started, "finished_at": iso(),
               **git_info(), "keyspace": "ecommerce_fixture", "aborted_low_memory": self.abort.is_set(),
               "host_free_memory_mb": {"before": self.mem[0]["mb"], "min_sampled": min(vals) if vals else None, "after": T.host_free_memory_mb(),
                                      "interval_s": 10, "stop_below_mb": LOW_MB},
               "timeline": self.timeline, "results": results, "claim": claim, "verdict": verdict, "notes": notes}
        base = OUT / f"{self.name}-{self.run_id}"
        base.with_suffix(".json").write_text(json.dumps(doc, indent=2, default=str) + chr(10), encoding="utf-8")
        base.with_suffix(".md").write_text(render_md(doc), encoding="utf-8", newline="\n")
        say(f"{self.name}: verdict={verdict}; evidence {base.with_suffix('.json').as_posix()}")
        return doc


def render_md(d: dict) -> str:
    lines = [f"# {d['test']} - run {d['run_id']}", "", d["description"], "", f"- started {d['started_at']}, finished {d['finished_at']}",
             f"- commit `{d['git_commit'][:12]}` (worktree dirty: {d['worktree_dirty']}); keyspace `{d['keyspace']}`",
             f"- host free memory MB before / min / after: {d['host_free_memory_mb']['before']} / {d['host_free_memory_mb']['min_sampled']} / {d['host_free_memory_mb']['after']}",
             f"- **Claim tested:** {d['claim']}", f"- **Verdict (what was measured):** {d['verdict']}", "", "## Timeline", ""]
    lines += [f"- `{e['t']}` {e['event']}" + (f" {json.dumps({k: v for k, v in e.items() if k not in ('t', 'event')}, default=str)}" if len(e) > 2 else "")
              for e in d["timeline"]]
    lines += ["", "## Results", "", "```json", json.dumps(d["results"], indent=2, default=str), "```", ""]
    if d["notes"]:
        lines += ["## Notes", ""] + [f"- {n}" for n in d["notes"]] + [""]
    return "\n".join(lines)


# ------------------------------------------------------------------ stack helpers
def fresh_stack() -> bool:
    T.t_stream_stop(argparse.Namespace())
    docker("rm", "-f", PRODUCER, LAGPROC, API)
    T.run("recovery", T.compose("down"))  # never -v
    if T.t_up(argparse.Namespace(profile=None)) != 0:
        return False
    cql("TRUNCATE ecommerce_fixture.session_intent_v2")
    return True


def start_stream(run_id: str, *, earliest: bool, max_offsets: int | None = None, watermark: str | None = None) -> int:
    if max_offsets:
        os.environ["STREAM_MAX_OFFSETS_PER_TRIGGER"] = str(max_offsets)
    return T.t_stream_start(argparse.Namespace(keyspace="fixture", run_id=run_id, starting_offsets="earliest" if earliest else None, watermark=watermark))


def run_producer(segments: str, *, rate: float | None = None, extra: list[str] | None = None, wait: bool = True) -> subprocess.Popen | int:
    """Run the replay producer for ``limit[@first-last]`` segments one after the other (1 worker: deterministic order)."""
    procs = []
    for seg in segments.split(","):
        limit, _, days = seg.partition("@")
        pace = ["--rate", str(int(rate))] if rate else ["--max"]
        cmd = T.compose("run", "--rm", "--name", PRODUCER, T.RUNNER, "python", "-m", "adaptive_recommender.streaming.replay_producer",
                        "--input", "data/generated/replay/S10", *pace, "--limit", limit, "--workers", "1", *(["--days", days] if days else []),
                        *(extra or []))
        log = open(ROOT / "evidence" / "logs" / f"recovery-producer-{T._timestamp()}.log", "w")
        p = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT)
        if not wait:
            return p
        procs.append(p.wait())
    return max(procs) if procs else 0


def stream_ready(run_id: str, timeout: int = 300) -> bool:
    t0 = time.monotonic()
    path = PROGRESS_DIR / f"{run_id}.jsonl"
    while time.monotonic() - t0 < timeout:
        if any(l.get("name") == "session_intent_replay" for l in jsonl(path)):
            return True
        time.sleep(3)
    return False


def replay_batches(run_id: str) -> list[dict]:
    return [l for l in jsonl(PROGRESS_DIR / f"{run_id}.jsonl") if l.get("name") == "session_intent_replay"]


def start_lag(run_id: str, duration: int) -> subprocess.Popen:
    docker("rm", "-f", LAGPROC)
    return subprocess.Popen(T.compose("run", "--rm", "--name", LAGPROC, T.RUNNER, "python", "-m", "adaptive_recommender.streaming.lag",
                                      "--progress", f"data/generated/metrics/stream_progress/{run_id}.jsonl", "--interval", "5",
                                      "--duration", str(duration), "--run-id", run_id),
                            stdout=open(ROOT / "evidence" / "logs" / f"recovery-lag-{run_id}.log", "w"), stderr=subprocess.STDOUT)


def lag_rows(run_id: str) -> list[dict]:
    return [r for r in jsonl(LAG_DIR / f"{run_id}.jsonl") if r.get("query") == "session_intent_replay"]


def wait_drained(run_id: str, after: datetime, timeout_s: int, test: Test) -> datetime | None:
    """First time (after ``after``) the replay query's lag is 0 in two consecutive samples."""
    t0 = time.monotonic()
    zeros = 0
    first = None
    while time.monotonic() - t0 < timeout_s and not test.abort.is_set():
        rows = [r for r in lag_rows(run_id) if parse_ts(r["ts"]) > after]
        test.check()
        zeros, first = 0, None
        for r in rows:
            if r["total_lag"] == 0:
                zeros += 1
                first = first or parse_ts(r["ts"])
            else:
                zeros, first = 0, None
        if zeros >= 2:
            return first
        time.sleep(5)
    test.check()
    return None


def compare(segments: str, label: str) -> dict:
    if CURRENT is not None:
        CURRENT.check()  # never compare after an abort: a half-loaded table would look like a mismatch
    path = f"evidence/recovery/compare-{label}.json"
    T.run("recovery", T.in_runner("python", "-m", "adaptive_recommender.recovery.compare", "--segments", segments, "--out", path, env=T.FIXTURE_ENV))
    p = ROOT / path
    return json.loads(p.read_text(encoding="utf-8")) if p.is_file() else {"error": "compare produced no output"}


# ------------------------------------------------------------------ R1
def r1(args: argparse.Namespace) -> int:
    t = Test("r1-kill-restart", f"Pre-load {args.events} replay events, start the stream, kill it after >= 3 completed replay batches, wait 20 s, restart from the same checkpoint, drain, compare Cassandra with the ground truth.")
    t.kill_on_abort = [PRODUCER, STREAM_CONTAINER]
    if not fresh_stack():
        return 1
    rid = t.run_id
    t.mark("clean stack up, fixture table truncated", run_id=rid)
    code = run_producer(str(args.events))
    t.mark("pre-load finished", producer_exit=code, events=args.events)
    t.check()
    if code != 0:
        t.finish({}, "-", "FAILED before the stream started", ["producer exit " + str(code)])
        return 1
    start_stream(rid, earliest=True, max_offsets=args.max_offsets)
    t.mark("stream started (earliest offsets)", max_offsets_per_trigger=args.max_offsets)
    ready = stream_ready(rid)
    t.check()
    if not ready:
        t.finish({}, "-", "FAILED: stream did not start", [])
        return 1
    lag = start_lag(rid, 1500)
    while not t.abort.is_set() and sum(1 for b in replay_batches(rid) if (b.get("numInputRows") or 0) > 0) < args.min_batches:
        time.sleep(2)
    before = [b for b in replay_batches(rid) if (b.get("numInputRows") or 0) > 0]
    rows_before = sum(b["numInputRows"] for b in before)
    killed_at = t.mark("docker kill spark-stream", completed_batches=len(before), last_batch_id=before[-1]["batchId"] if before else None, input_rows_in_completed_batches=rows_before)
    docker("kill", STREAM_CONTAINER)
    time.sleep(20)
    restarted_at = t.mark("restart (same run id = same checkpoint)")
    start_stream(rid, earliest=True, max_offsets=args.max_offsets)
    first_batch_at = None
    t0 = time.monotonic()
    while time.monotonic() - t0 < 600 and not t.abort.is_set() and first_batch_at is None:
        for b in replay_batches(rid):
            if (b.get("numInputRows") or 0) > 0 and parse_ts(b["logged_at"]) > restarted_at:
                first_batch_at = parse_ts(b["logged_at"])
                break
        time.sleep(2)
    t.mark("first completed batch after restart", at=iso(first_batch_at) if first_batch_at else None)
    drained_at = wait_drained(rid, restarted_at, 1200, t)
    if drained_at is not None:
        t.mark("lag drained to 0 (two samples)", at=iso(drained_at))
    else:
        t.mark("lag did NOT drain within the timeout")
    time.sleep(15)
    docker("rm", "-f", LAGPROC)
    after = replay_batches(rid)
    batches_after = [b for b in after if parse_ts(b["logged_at"]) > restarted_at and (b.get("numInputRows") or 0) > 0]
    T.t_stream_stop(argparse.Namespace())
    comp = compare(str(args.events), f"r1-{rid}")
    lag.wait(timeout=30)
    results = {"events_preloaded": args.events, "max_offsets_per_trigger": args.max_offsets,
               "completed_batches_before_kill": len(before), "input_rows_before_kill": rows_before,
               "first_batch_after_restart_s": round((first_batch_at - restarted_at).total_seconds(), 1) if first_batch_at else None,
               "recovery_time_restart_to_first_batch_s": round((first_batch_at - restarted_at).total_seconds(), 1) if first_batch_at else None,
               "lag_drain_time_restart_to_zero_s": round((drained_at - restarted_at).total_seconds(), 1) if drained_at else None,
               "input_rows_after_restart": sum(b["numInputRows"] for b in batches_after),
               "rows_dropped_by_watermark_total": sum(int(b.get("stateRowsDroppedByWatermark") or 0) for b in after),
               "comparison": comp}
    ok = bool(comp.get("equal"))
    verdict = ("final session_intent_v2 equals the ground truth (0 missing, 0 extra, 0 mismatches)" if ok else
               f"MISMATCH: missing {comp.get('missing_keys')}, extra {comp.get('extra_keys')}, raw_score {comp.get('raw_score_mismatches')}, event_count {comp.get('event_count_mismatches')}")
    notes = ["Processing is at-least-once from the checkpoint (the batch in flight at the kill is read again); the sink is an idempotent upsert on the primary key and Spark restores the aggregation state from the checkpoint, so the final table can equal the ground truth. This test shows one kill, not a proof.",
             f"Kill timing: after {len(before)} completed replay batches (>= {args.min_batches} required); a batch may have been in flight."]
    t.finish(results, "At-least-once processing with checkpointed state and idempotent upsert keys: the final state equals the ground truth after a kill and restart.", verdict, notes)
    return 0 if ok else 1


# ------------------------------------------------------------------ R2
def r2(args: argparse.Namespace) -> int:
    t = Test("r2-duplicate-replay", f"Replay the same {args.events} events twice within the watermark horizon (state must not change), then advance the watermark with newer events (export day {args.later_day}) and replay the same events a third time (they must be dropped as late).")
    t.kill_on_abort = [PRODUCER, STREAM_CONTAINER]
    if not fresh_stack():
        return 1
    rid = t.run_id
    start_stream(rid, earliest=False)
    ready = stream_ready(rid)
    t.check()
    if not ready:
        t.finish({}, "-", "FAILED: stream did not start", [])
        return 1
    lag = start_lag(rid, 1500)
    time.sleep(10)

    def phase(label: str, segments: str, expected_rows: int, extra: list[str] | None = None) -> dict:
        """Run the producer, then wait until the replay query has read ``expected_rows`` rows since the start (dropped rows count as read)."""
        since = now()
        run_producer(segments, extra=extra)
        t0 = time.monotonic()
        while time.monotonic() - t0 < 600 and not t.abort.is_set():
            got = sum(int(b.get("numInputRows") or 0) for b in replay_batches(rid) if parse_ts(b["logged_at"]) > since)
            if got >= expected_rows:
                break
            time.sleep(3)
        t.check()
        time.sleep(8)
        batches = [b for b in replay_batches(rid) if parse_ts(b["logged_at"]) > since]
        return {"phase": label, "expected_input_rows": expected_rows, "input_rows": sum(int(b.get("numInputRows") or 0) for b in batches),
                "rows_dropped_by_watermark": sum(int(b.get("stateRowsDroppedByWatermark") or 0) for b in batches),
                "state_rows_last": batches[-1].get("stateRowsTotal") if batches else None, "watermark_last": next((b.get("watermark") for b in reversed(batches) if b.get("watermark")), None)}

    phases = []
    t.mark("pass 1: first replay, every event sent twice back to back (--duplicate-fraction 1.0)")
    phases.append(phase("pass1_first_replay_each_event_sent_twice", str(2 * args.events), 2 * args.events, ["--duplicate-fraction", "1.0"]))  # --limit counts duplicates: 2x limit = `events` distinct events
    c1 = compare(str(args.events), f"r2-{rid}-pass1")
    t.mark("pass 2: the same events again (inside the watermark horizon)"); phases.append(phase("pass2_duplicate_within_watermark", str(args.events), args.events))
    c2 = compare(str(args.events), f"r2-{rid}-pass2")
    later = f"{args.later_events}@{args.later_day}-{args.later_day}"
    t.mark("advance the watermark with newer events", segment=later); phases.append(phase("advance_watermark_newer_events", later, args.later_events))
    t.mark("pass 3: the same first events again (now behind the watermark)"); phases.append(phase("pass3_duplicate_after_watermark", str(args.events), args.events))
    c3 = compare(f"{args.events},{later}", f"r2-{rid}-pass3")
    docker("rm", "-f", LAGPROC)
    T.t_stream_stop(argparse.Namespace())
    lag.wait(timeout=30)
    unchanged = (c2.get("actual_event_count_sum") == c1.get("actual_event_count_sum") and c2.get("equal") is True)
    results = {"events": args.events, "later_day": args.later_day, "later_events": args.later_events, "phases": phases,
               "after_pass1_vs_ground_truth": c1, "after_pass2_vs_ground_truth_of_single_run": c2, "after_pass3_vs_ground_truth_first_plus_newer": c3,
               "state_unchanged_by_duplicate_within_watermark": unchanged}
    ok = unchanged and bool(c3.get("equal")) and bool(c1.get("equal"))
    verdict = (f"pass 2 left the table identical to a single run ({c2.get('actual_event_count_sum')} events counted); pass 3 added no duplicates ({phases[3]['input_rows']} rows read, {phases[3]['rows_dropped_by_watermark']} dropped as late by the watermark counter)" if ok
               else f"DIFFERENCE: pass1 equal={c1.get('equal')}, pass2 equal={c2.get('equal')} (sum {c2.get('actual_event_count_sum')} vs {c1.get('actual_event_count_sum')}), pass3 equal={c3.get('equal')}")
    t.finish(results, "A duplicate replay inside the watermark leaves the state unchanged (dedup by event_id); after the watermark advanced, a third replay of the old events is dropped as late.", verdict,
             ["Duplicates inside the watermark are removed by `dropDuplicatesWithinWatermark(event_id)`; rows behind the watermark are dropped by the window/watermark rule, not by dedup. Counts are exactly those in `phases`.",
              "Pass 1 sends every event twice back to back (`--duplicate-fraction 1.0`), so its duplicates are inside the horizon: they test the event_id dedup directly (input rows = 2x events, table = single-run ground truth).",
              "Pass 2 re-sends 50,000 events whose event time spans several hours, but the watermark is only 10 min behind the newest event: re-sent rows older than the watermark are counted by the late-row counter (`rows_dropped_by_watermark`), the rest (input - dropped, derived, not separately measured) is inside the horizon and removed by dedup.",
              "The ground truth for pass 3 is the first events plus the newer events (the old duplicates must not be counted twice)."])
    return 0 if ok else 1


# ------------------------------------------------------------------ R3
def r3(args: argparse.Namespace) -> int:
    t = Test("r3-cassandra-outage", f"Replay {args.events} events at {args.rate}/s; stop Cassandra for {args.outage_s} s during the stream; observe the stream, then verify the final state against the ground truth. Container restart policy set to on-failure (docker update).")
    t.kill_on_abort = [PRODUCER, STREAM_CONTAINER]
    if not fresh_stack():
        return 1
    rid = t.run_id
    start_stream(rid, earliest=False)
    ready = stream_ready(rid)
    t.check()
    if not ready:
        t.finish({}, "-", "FAILED: stream did not start", [])
        return 1
    docker("update", "--restart", "on-failure:20", STREAM_CONTAINER)
    t.mark("restart policy set", policy="on-failure:20")
    lag = start_lag(rid, 1800)
    prod = run_producer(str(args.events), rate=args.rate, wait=False)
    t0 = time.monotonic()
    while time.monotonic() - t0 < args.outage_after_s and not t.abort.is_set():
        time.sleep(1)
    n_before = len([b for b in replay_batches(rid) if (b.get("numInputRows") or 0) > 0])
    stopped_at = t.mark("docker stop cassandra", completed_batches=n_before)
    docker("stop", CASSANDRA)
    states = []
    t1 = time.monotonic()
    while time.monotonic() - t1 < args.outage_s and not t.abort.is_set():
        s = docker("inspect", "-f", "{{.State.Status}} {{.State.ExitCode}} {{.RestartCount}}", STREAM_CONTAINER).stdout.strip()
        if not states or states[-1]["state"] != s:
            states.append({"t": iso(), "state": s})
        time.sleep(3)
    started_at = t.mark("docker start cassandra")
    docker("start", CASSANDRA)
    healthy_at = None
    t2 = time.monotonic()
    while time.monotonic() - t2 < 180:
        if "healthy" == docker("inspect", "-f", "{{.State.Health.Status}}", CASSANDRA).stdout.strip():
            healthy_at = now()
            break
        time.sleep(3)
    t.mark("cassandra healthy again", at=iso(healthy_at) if healthy_at else None)
    first_ok = None
    t3 = time.monotonic()
    while time.monotonic() - t3 < 900 and not t.abort.is_set() and first_ok is None:
        s = docker("inspect", "-f", "{{.State.Status}} {{.State.ExitCode}} {{.RestartCount}}", STREAM_CONTAINER).stdout.strip()
        if not states or states[-1]["state"] != s:
            states.append({"t": iso(), "state": s})
        for b in replay_batches(rid):
            if (b.get("numInputRows") or 0) > 0 and healthy_at and parse_ts(b["logged_at"]) > healthy_at:
                first_ok = parse_ts(b["logged_at"])
                break
        time.sleep(3)
    t.mark("first completed batch after Cassandra is back", at=iso(first_ok) if first_ok else None)
    if isinstance(prod, subprocess.Popen):
        prod.wait(timeout=1200)
    drained = wait_drained(rid, max(now(), healthy_at or started_at), 1500, t)  # only samples after the producer finished count
    if drained is not None:
        t.mark("lag drained", at=iso(drained))
    else:
        t.mark("lag did NOT drain within the timeout")
    time.sleep(15)
    docker("rm", "-f", LAGPROC)
    logs = docker("logs", "--tail", "400", STREAM_CONTAINER)
    errtxt = [l for l in (logs.stdout + logs.stderr).splitlines() if any(k in l for k in ("NoHostAvailable", "Exception", "ERROR", "Query terminated", "StreamingQueryException"))][:8]
    final = docker("inspect", "-f", "{{.State.Status}} {{.RestartCount}}", STREAM_CONTAINER).stdout.strip()
    T.t_stream_stop(argparse.Namespace())
    comp = compare(str(args.events), f"r3-{rid}")
    lag.wait(timeout=30)
    results = {"events": args.events, "rate": args.rate, "outage_seconds_requested": args.outage_s,
               "outage_actual_s": round(((healthy_at or started_at) - stopped_at).total_seconds(), 1),
               "container_state_changes": states, "final_container_state_and_restart_count": final,
               "stream_log_errors_sample": errtxt,
               "time_cassandra_healthy_to_first_batch_s": round((first_ok - healthy_at).total_seconds(), 1) if first_ok and healthy_at else None,
               "time_cassandra_healthy_to_lag_zero_s": round((drained - healthy_at).total_seconds(), 1) if drained and healthy_at else None,
               "comparison": comp}
    ok = bool(comp.get("equal"))
    verdict = ("final state equals the ground truth after the outage" if ok else
               f"MISMATCH after the outage: missing {comp.get('missing_keys')}, extra {comp.get('extra_keys')}, raw_score {comp.get('raw_score_mismatches')}, event_count {comp.get('event_count_mismatches')}")
    t.finish(results, "After a 60 s Cassandra outage the stream recovers (restart on failure) and the final state equals the ground truth.", verdict,
             ["Whether the stream fails fast or retries inside the connector is shown by `container_state_changes` and `stream_log_errors_sample`; this is one outage of one length."])
    return 0 if ok else 1


# ------------------------------------------------------------------ API helpers (R4, R5)
def http(method: str, path: str, body: dict | None = None, timeout: float = 15.0) -> tuple[int | None, Any, float]:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(API_URL + path, data=data, method=method, headers={"Content-Type": "application/json"})
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, json.loads(r.read().decode("utf-8") or "null"), time.perf_counter() - t0
    except urllib.error.HTTPError as e:
        try:
            payload = json.loads(e.read().decode("utf-8"))
        except Exception:  # noqa: BLE001
            payload = None
        return e.code, payload, time.perf_counter() - t0
    except Exception as e:  # noqa: BLE001 - connection refused, timeout ...
        return None, {"error": type(e).__name__}, time.perf_counter() - t0


def start_api() -> bool:
    docker("rm", "-f", API)
    T.run("recovery", T.compose("run", "-d", "--name", API, "-p", "8000:8000", "-e", "CASSANDRA_KEYSPACE=ecommerce_fixture",
                                "-e", "API_PRODUCE_TO_KAFKA=true", T.RUNNER, "uvicorn", "api.main:app", "--host", "0.0.0.0", "--port", "8000"))
    for _ in range(60):
        code, _, _ = http("GET", "/health", timeout=3)
        if code == 200:
            return True
        time.sleep(2)
    return False


def event_payload(run_id: str, n: int, product: dict) -> dict:
    return {"schema_version": 1, "event_id": f"r-{run_id}-{n}", "event_time": iso(), "event_type": "view", "product_id": product["product_id"],
            "category_code": product.get("category_code") or "electronics.smartphone", "brand": product.get("brand"), "price": product.get("average_price") or 100.0,
            "user_id": "user-1", "user_session": f"recovery-{run_id}", "event_source": "browser"}


def pick_product() -> dict | None:
    code, body, _ = http("GET", "/products?limit=20")
    items = body if isinstance(body, list) else (body or {}).get("items") or (body or {}).get("products") or []
    return next((p for p in items if "smartphone" in str(p.get("category_code"))), items[0] if items else None)


def r4(args: argparse.Namespace) -> int:
    t = Test("r4-kafka-outage-api", "Stop Kafka; POST /events must answer 503 within 2.5 s (no hang, no 202); restart Kafka; the API accepts events again without restarting the API.")
    if not fresh_stack():
        return 1
    if not start_api():
        t.finish({}, "-", "FAILED: API did not start", [])
        return 1
    rid = t.run_id
    product = pick_product()
    if not product:
        t.finish({}, "-", "FAILED: no product from GET /products", [])
        return 1
    base = http("POST", "/events", event_payload(rid, 0, product))
    t.mark("baseline POST /events", status=base[0], seconds=round(base[2], 3))
    docker("stop", KAFKA)
    stopped = t.mark("docker stop kafka")
    during = []
    for n in range(1, args.posts + 1):
        c, body, s = http("POST", "/events", event_payload(rid, n, product))
        during.append({"n": n, "status": c, "seconds": round(s, 3), "error_code": (body or {}).get("error", {}).get("code") if isinstance(body, dict) and isinstance(body.get("error"), dict) else (body or {}).get("code") if isinstance(body, dict) else None})
        time.sleep(1)
    reco = http("GET", "/recommendations/user-1?limit=5")
    health = http("GET", "/health")
    t.mark("during outage", health=health[0], recommendations_status=reco[0])
    docker("start", KAFKA)
    started = t.mark("docker start kafka")
    accepted_at, attempts = None, []
    while not t.abort.is_set():
        c, _, s = http("POST", "/events", event_payload(rid, 100 + len(attempts), product))
        attempts.append({"status": c, "seconds": round(s, 3), "t": iso()})
        if c == 202:
            accepted_at = now()
            break
        if (now() - started).total_seconds() > 240:
            break
        time.sleep(2)
    t.mark("first 202 after restart", at=iso(accepted_at) if accepted_at else None)
    docker("rm", "-f", API)
    all503 = all(d["status"] == 503 for d in during)
    max_s = max((d["seconds"] for d in during), default=None)
    results = {"baseline": {"status": base[0], "seconds": round(base[2], 3)}, "during_outage": during, "max_seconds_during_outage": max_s,
               "all_503": all503, "within_2_5_s": bool(max_s is not None and max_s <= 2.5), "recommendations_during_outage": {"status": reco[0]},
               "health_during_outage": {"status": health[0]}, "restart_attempts": attempts[-6:],
               "time_kafka_start_to_first_202_s": round((accepted_at - started).total_seconds(), 1) if accepted_at else None, "api_restarted": False,
               "ui_error_state_screenshot": "not captured by this script (needs a browser session); see the plan row"}
    ok = all503 and results["within_2_5_s"] and accepted_at is not None
    verdict = (f"{len(during)} POSTs during the outage all answered 503, max {max_s} s; 202 again {results['time_kafka_start_to_first_202_s']} s after Kafka was started, API not restarted" if ok
               else f"DIFFERENCE: statuses {[d['status'] for d in during]}, max {max_s} s, recovered={accepted_at is not None}")
    t.finish(results, "With Kafka down POST /events returns 503 within 2.5 s; after Kafka is back it is accepted again without restarting the API.", verdict,
             ["Recommendations read from Cassandra, so they keep working while Kafka is down (status recorded)."])
    return 0 if ok else 1


def reco_signature(body: Any) -> list:
    items = (body or {}).get("recommendations") or (body or {}).get("items") or []
    return [(i.get("product_id"), i.get("final_score", i.get("score"))) for i in items]


def r5(args: argparse.Namespace) -> int:
    t = Test("r5-restart-api", "Kill the API container while a client polls GET /recommendations; the client sees errors, then recovery after the API is restarted; the recommendations before and after are identical (stateless API).")
    if not fresh_stack():
        return 1
    if not start_api():
        t.finish({}, "-", "FAILED: API did not start", [])
        return 1
    url = "/recommendations/user-1?limit=10&user_session=recovery-r5"
    before = http("GET", url)
    sig_before = reco_signature(before[1])
    t.mark("recommendations before the kill", status=before[0], items=len(sig_before))
    samples: list[dict] = []
    stop = threading.Event()

    def poll() -> None:
        while not stop.is_set():
            c, _, s = http("GET", url, timeout=3)
            samples.append({"t": iso(), "status": c, "seconds": round(s, 3)})
            time.sleep(0.5)

    th = threading.Thread(target=poll, daemon=True)
    th.start()
    time.sleep(5)
    killed = t.mark("docker kill api")
    docker("kill", API)
    time.sleep(10)
    restarted = t.mark("restart api")
    ok_start = start_api()
    t0 = time.monotonic()
    while time.monotonic() - t0 < 60 and not any(s["status"] == 200 and parse_ts(s["t"]) > restarted for s in samples):
        time.sleep(1)
    time.sleep(3)
    stop.set()
    th.join(timeout=10)
    after = http("GET", url)
    sig_after = reco_signature(after[1])
    errors = [s for s in samples if s["status"] != 200]
    first_ok = next((parse_ts(s["t"]) for s in samples if s["status"] == 200 and parse_ts(s["t"]) > restarted), None)
    docker("rm", "-f", API)
    results = {"polls": len(samples), "poll_errors": len(errors), "error_statuses": sorted({str(s["status"]) for s in errors}),
               "first_error_after_kill_s": round((parse_ts(errors[0]["t"]) - killed).total_seconds(), 2) if errors else None,
               "time_restart_to_first_200_s": round((first_ok - restarted).total_seconds(), 1) if first_ok else None, "api_started_again": ok_start,
               "recommendations_before": sig_before, "recommendations_after": sig_after, "identical": sig_before == sig_after and bool(sig_before),
               "ui_error_state_screenshot": "not captured by this script (needs a browser session); see the plan row"}
    ok = bool(errors) and first_ok is not None and results["identical"]
    verdict = (f"{len(errors)} of {len(samples)} polls failed while the API was down, 200 again {results['time_restart_to_first_200_s']} s after the restart; the recommendations before and after are identical" if ok
               else f"DIFFERENCE: errors={len(errors)}, recovered={first_ok is not None}, identical={results['identical']}")
    t.finish(results, "Killing the API during polling gives errors, then recovery after the restart, with identical recommendations (stateless API).", verdict, [])
    return 0 if ok else 1


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = p.add_subparsers(dest="name", required=True)
    a = sub.add_parser("r1")
    a.add_argument("--events", type=int, default=500000)
    a.add_argument("--max-offsets", type=int, default=50000)
    a.add_argument("--min-batches", type=int, default=3)
    b = sub.add_parser("r2")
    b.add_argument("--events", type=int, default=50000)
    b.add_argument("--later-day", type=int, default=10)
    b.add_argument("--later-events", type=int, default=20000)
    c = sub.add_parser("r3")
    c.add_argument("--events", type=int, default=150000)
    c.add_argument("--rate", type=float, default=2000)
    c.add_argument("--outage-after-s", type=int, default=30)
    c.add_argument("--outage-s", type=int, default=60)
    d = sub.add_parser("r4")
    d.add_argument("--posts", type=int, default=5)
    sub.add_parser("r5")
    args = p.parse_args()
    try:
        return {"r1": r1, "r2": r2, "r3": r3, "r4": r4, "r5": r5}[args.name](args)
    except Aborted:
        say(ABORT_VERDICT)
        return CURRENT.abort_finish() if CURRENT is not None else 3


if __name__ == "__main__":
    raise SystemExit(main())
