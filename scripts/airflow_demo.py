#!/usr/bin/env python3
"""P11-T2 (D-36) Airflow demo orchestration - host side.

    python scripts/airflow_demo.py up            # build + start the `airflow` profile, wait for the web server
    python scripts/airflow_demo.py import-check  # DAG import errors + task order -> evidence/airflow/dag-import-check-<id>.txt
    python scripts/airflow_demo.py run           # unpause, trigger one manual run, follow it, collect logs + timings + host memory
    python scripts/airflow_demo.py collect --run-id <id>   # record an existing run (states, times, logs)
    python scripts/airflow_demo.py down          # stop and remove the airflow service only (no -v)

Host free memory is sampled every 10 s during `run`; below 1000 MB the DAG is paused, the running compose job containers are stopped and the
script exits 3 (write the WAITING FOR OWNER row). Evidence goes to `evidence/airflow/`.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import threading
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import tasks as T  # noqa: E402

ROOT = T.ROOT
EVIDENCE = ROOT / "evidence" / "airflow"
CONTAINER = "codebase-airflow-1"
DAG = "daily_batch"
LOW_MB = 1000


def now() -> str:
    return datetime.now(timezone.utc).isoformat()


def host_project_dir() -> str:
    """The project path as the Docker VM (Docker Desktop, WSL2) sees the Windows drive: D:\\x\\y -> /run/desktop/mnt/host/d/x/y."""
    p = ROOT.resolve()
    if sys.platform == "win32":
        drive = p.drive.rstrip(":").lower()
        return "/run/desktop/mnt/host/" + drive + "/" + "/".join(p.parts[1:])
    return str(p)


def compose(*args: str) -> list[str]:
    return ["docker", "compose", "--profile", "airflow", *args]


def af(*args: str, timeout: int = 300) -> subprocess.CompletedProcess:
    return subprocess.run(["docker", "exec", CONTAINER, "airflow", *args], capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout)


def up(_: argparse.Namespace) -> int:
    env = {**os.environ, "AIRFLOW_HOST_PROJECT_DIR": host_project_dir()}
    print(f"HOST_PROJECT_DIR for the Airflow container: {env['AIRFLOW_HOST_PROJECT_DIR']}")
    code = subprocess.run(compose("up", "-d", "--build", "airflow"), env=env, cwd=ROOT).returncode
    if code:
        return code
    for _ in range(120):
        try:
            with urllib.request.urlopen("http://localhost:8085/health", timeout=5) as r:
                body = json.loads(r.read().decode("utf-8"))
                if body.get("scheduler", {}).get("status") == "healthy" and body.get("metadatabase", {}).get("status") == "healthy":
                    print("Airflow healthy:", body)
                    return 0
        except Exception:  # noqa: BLE001 - not up yet
            pass
        time.sleep(5)
    print("Airflow did not become healthy in 10 minutes; last 40 lines of the container log:")
    print(subprocess.run(["docker", "logs", "--tail", "40", CONTAINER], capture_output=True, text=True, encoding="utf-8", errors="replace").stdout[-4000:])
    return 1


def import_check(_: argparse.Namespace) -> int:
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    run_id = T._timestamp()
    lines = [f"# DAG import check  {now()}"]
    ver = af("version")
    errs = af("dags", "list-import-errors")
    dags = af("dags", "list", "-o", "json")
    tasks = af("tasks", "list", DAG, "--tree")
    state = af("dags", "details", DAG, "-o", "json")
    lines += [f"airflow version: {ver.stdout.strip()}", "", "$ airflow dags list-import-errors", errs.stdout.strip() or "(none)", errs.stderr.strip()[-500:],
              "", "$ airflow dags list -o json", dags.stdout.strip()[-1500:], "", f"$ airflow tasks list {DAG} --tree", tasks.stdout.strip(), ""]
    try:
        d = json.loads(state.stdout)
        d = d[0] if isinstance(d, list) else d
        lines.append(f"paused at creation: is_paused={d.get('is_paused')} schedule={d.get('timetable_summary') or d.get('schedule_interval')} catchup={d.get('catchup')}")
    except (ValueError, IndexError):
        lines.append("dag details: " + state.stdout.strip()[:500])
    ok = "No data found" in errs.stdout or not errs.stdout.strip() or "no import errors" in errs.stdout.lower()
    ok = ok and DAG in dags.stdout
    lines.append(f"\nRESULT: {'NO IMPORT ERRORS' if ok else 'IMPORT ERRORS OR DAG MISSING'}")
    path = EVIDENCE / f"dag-import-check-{run_id}.txt"
    path.write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")
    print("\n".join(lines))
    print(path)
    return 0 if ok else 1


def parse_json_output(text: str):
    """The JSON value of a CLI output that may start with log lines (`airflow ... -o json` prints "Loaded API auth backend ..." first).
    Tries every line that starts a JSON array / object and returns the first value that decodes; None if there is none."""
    decoder = json.JSONDecoder()
    pos = 0
    for line in text.splitlines(keepends=True):
        stripped = line.lstrip()
        if stripped.startswith(("[", "{")):
            try:
                value, _ = decoder.raw_decode(text[pos + len(line) - len(stripped):])
                return value
            except ValueError:
                pass
        pos += len(line)
    return None


MEM_INTERVAL_S = 10.0


class MemGuard:
    """Host-memory guard of a DAG run: samples every ``MEM_INTERVAL_S`` s from ``start()`` until ``stop()``; below ``LOW_MB`` it pauses the DAG and
    stops the running job containers once. It is independent of everything else the run does (parsing, polling): it ends only with ``stop()``."""

    def __init__(self) -> None:
        self.stop_event, self.abort = threading.Event(), threading.Event()
        self.samples: list[dict] = [{"t": now(), "mb": T.host_free_memory_mb(), "phase": "before"}]
        self.thread = threading.Thread(target=self._loop, daemon=True)

    def start(self) -> "MemGuard":
        self.thread.start()
        return self

    def _loop(self) -> None:
        while not self.stop_event.wait(MEM_INTERVAL_S):
            mb = T.host_free_memory_mb()
            self.samples.append({"t": now(), "mb": mb})
            if mb is not None and mb < LOW_MB and not self.abort.is_set():
                self.abort.set()
                print(f"ABORT: host free memory {mb} MB < {LOW_MB} MB: pausing the DAG and stopping the job containers", flush=True)
                af("dags", "pause", DAG)
                ids = subprocess.run(["docker", "ps", "-q", "--filter", "name=codebase-spark-runner-run"], capture_output=True, text=True).stdout.split()
                if ids:
                    subprocess.run(["docker", "stop", *ids], capture_output=True)

    def stop(self) -> None:
        self.stop_event.set()
        self.thread.join(timeout=15)

    def summary(self) -> dict:
        vals = [m["mb"] for m in self.samples if m["mb"] is not None]
        return {"before": self.samples[0]["mb"], "min_sampled": min(vals) if vals else None, "after": T.host_free_memory_mb(),
                "samples": self.samples, "interval_s": MEM_INTERVAL_S, "stop_below_mb": LOW_MB}


def newest_run_id() -> str | None:
    runs = parse_json_output(af("dags", "list-runs", "-d", DAG, "-o", "json").stdout)
    runs = [r for r in (runs or []) if isinstance(r, dict) and r.get("run_id")]
    return max(runs, key=lambda r: str(r.get("start_date") or r.get("execution_date") or ""))["run_id"] if runs else None


def collect(run_id: str, state: str, wall: float, guard: MemGuard | None) -> Path:
    """Per-task states and times (Airflow metadata), the task logs and the host memory record of one DAG run -> evidence/airflow/run-<id>/."""
    rows = parse_json_output(af("tasks", "states-for-dag-run", DAG, run_id, "-o", "json").stdout) or []
    safe = run_id.replace(":", "-").replace("+", "_")
    out = EVIDENCE / f"run-{safe}"
    out.mkdir(parents=True, exist_ok=True)
    subprocess.run(["docker", "cp", f"{CONTAINER}:/opt/airflow/logs/dag_id={DAG}/run_id={run_id}", str(out / "task-logs")], capture_output=True)
    summary = {"dag": DAG, "dag_run_id": run_id, "state": state, "wall_seconds": wall, "tasks": rows,
               "aborted_low_memory": bool(guard and guard.abort.is_set()), "host_free_memory_mb": guard.summary() if guard else None,
               "finished_at": now(), "scratch_keyspace": "ecommerce_airflow_demo"}
    (out / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    md = [f"# daily_batch run {run_id}", "", f"state: **{state}**" + (f", wall {wall} s" if wall else ""), "", "| task | state | start | end | seconds |", "|---|---|---|---|---|"]
    for r in rows:
        sec = ""
        try:
            sec = f"{(datetime.fromisoformat(r['end_date']) - datetime.fromisoformat(r['start_date'])).total_seconds():.0f}"
        except (TypeError, ValueError, KeyError):
            pass
        md.append(f"| {r.get('task_id')} | {r.get('state')} | {r.get('start_date')} | {r.get('end_date')} | {sec} |")
    if guard:
        h = summary["host_free_memory_mb"]
        md += ["", f"host free memory MB before / min / after: {h['before']} / {h['min_sampled']} / {h['after']}"]
    (out / "timings.md").write_text("\n".join(md) + "\n", encoding="utf-8", newline="\n")
    print("\n".join(md))
    return out


def run(_: argparse.Namespace) -> int:
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    guard = MemGuard().start()  # BEFORE anything else and until the run has ended, whatever happens to the parsing below
    t0 = time.monotonic()
    state, run_id = "unknown", None
    try:
        af("dags", "unpause", DAG)
        trig = af("dags", "trigger", DAG, "-o", "json")
        print(trig.stdout.strip()[-800:], trig.stderr.strip()[-400:])
        parsed = parse_json_output(trig.stdout)
        run_id = (parsed[0] if isinstance(parsed, list) and parsed else parsed or {}).get("dag_run_id") if parsed else None
        if not run_id:  # the trigger may have worked although its output was not parseable: take the newest run instead of giving up
            print("could not read the run id from the trigger output; using the newest DAG run")
            time.sleep(5)
            run_id = newest_run_id()
        if not run_id:
            print("could not trigger the DAG")
            return 1
        state = "queued"
        while time.monotonic() - t0 < 3 * 3600 and not guard.abort.is_set():
            runs = parse_json_output(af("dags", "list-runs", "-d", DAG, "-o", "json").stdout) or []
            state = next((r["state"] for r in runs if isinstance(r, dict) and r.get("run_id") == run_id), state)
            if state in ("success", "failed"):
                break
            time.sleep(20)
    finally:
        guard.stop()  # only now, after the run ended (or the script is leaving anyway)
        af("dags", "pause", DAG)  # leave it paused: no further scheduled runs
    out = collect(run_id, state, round(time.monotonic() - t0, 1), guard)
    print(out)
    return 3 if guard.abort.is_set() else (0 if state == "success" else 1)


def collect_cmd(args: argparse.Namespace) -> int:
    """Record an existing run (for example one started by hand) without triggering anything: `airflow_demo.py collect --run-id <id>`."""
    runs = parse_json_output(af("dags", "list-runs", "-d", DAG, "-o", "json").stdout) or []
    state = next((r["state"] for r in runs if isinstance(r, dict) and r.get("run_id") == args.run_id), "unknown")
    print(collect(args.run_id, state, 0.0, None))
    return 0


def down(_: argparse.Namespace) -> int:
    env = {**os.environ, "AIRFLOW_HOST_PROJECT_DIR": host_project_dir()}
    # `compose down` would stop the WHOLE project (HDFS, Cassandra, Kafka); only the airflow service is stopped and removed here (no -v)
    subprocess.run(compose("stop", "airflow"), env=env, cwd=ROOT)
    return subprocess.run(compose("rm", "-f", "airflow"), env=env, cwd=ROOT).returncode


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("cmd", choices=("up", "import-check", "run", "collect", "down"))
    p.add_argument("--run-id", default=None, help="collect: the dag_run_id to record")
    args = p.parse_args()
    return {"up": up, "import-check": import_check, "run": run, "collect": collect_cmd, "down": down}[args.cmd](args)


if __name__ == "__main__":
    raise SystemExit(main())
