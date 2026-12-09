#!/usr/bin/env python3
"""Cross-platform task runner (Plan 2, decision D-04, task P1-T6).

Usage:  python scripts/tasks.py <target> [options]      (Windows PowerShell)
        python3 scripts/tasks.py <target> [options]     (macOS; `make <target>` is an alias)

Standard library only. Every target prints the exact command it runs, tees the output
to ``evidence/logs/<target>-<UTC timestamp>.log`` (git-ignored), and returns the child
exit code. Spark/Kafka/Cassandra work runs inside the ``spark-runner`` container
(decision D-03); only pure-Python checks run on the host.

Targets whose implementation belongs to a later Plan 2 task exit with code 2 and name
that task instead of pretending to succeed.
"""

from __future__ import annotations

import argparse
import shutil
import socket
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Sequence

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

from adaptive_recommender.common.config import Settings, load_dotenv  # noqa: E402  (stdlib-only module)

LOG_DIR = ROOT / "evidence" / "logs"
RUNNER = "spark-runner"
INIT_SERVICES = ("kafka-init", "cassandra-init", "hdfs-init")  # one-shot services started by `up`
CHECK_PORTS = {9092: "Kafka", 9042: "Cassandra", 8020: "HDFS NameNode RPC", 9870: "HDFS NameNode UI", 8000: "API"}
CONTAINER_NAME_HINTS = ("adaptive", "codebase")  # compose project / container_name prefixes we own
EXIT_NOT_IMPLEMENTED = 2
EXIT_TOOL_MISSING = 127


# --------------------------------------------------------------------------- helpers
def _timestamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def _quote(arg: str) -> str:
    return f'"{arg}"' if (" " in arg or not arg) else arg


def format_command(cmd: Sequence[str]) -> str:
    return " ".join(_quote(str(c)) for c in cmd)


def _resolve(cmd: Sequence[str]) -> list[str] | None:
    """Resolve the executable (handles npm.cmd on Windows); None if it is not installed."""
    exe = shutil.which(cmd[0])
    if exe is None:
        return None
    return [exe, *map(str, cmd[1:])]


LAST_LOG: dict[str, Path] = {}  # target -> log file of its most recent `run`


def run(target: str, cmd: Sequence[str], cwd: Path = ROOT, env: dict[str, str] | None = None) -> int:
    """Print, run, and tee ``cmd``; return its exit code."""
    print(f"+ {format_command(cmd)}", flush=True)
    resolved = _resolve(cmd)
    if resolved is None:
        print(f"ERROR: '{cmd[0]}' is not installed or not on PATH.", file=sys.stderr)
        return EXIT_TOOL_MISSING
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    log_path = LOG_DIR / f"{target}-{_timestamp()}.log"
    LAST_LOG[target] = log_path
    with log_path.open("w", encoding="utf-8") as log:
        log.write(f"# target: {target}\n# cwd: {cwd}\n# command: {format_command(cmd)}\n")
        log.write(f"# started_utc: {datetime.now(timezone.utc).isoformat()}\n")
        proc = subprocess.Popen(
            resolved, cwd=str(cwd), env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, encoding="utf-8", errors="replace", bufsize=1,
        )
        assert proc.stdout is not None
        for line in proc.stdout:
            sys.stdout.write(line)
            log.write(line)
        code = proc.wait()
        log.write(f"# exit_code: {code}\n# finished_utc: {datetime.now(timezone.utc).isoformat()}\n")
    print(f"[{target}] exit {code}; log: {log_path.relative_to(ROOT)}", flush=True)
    return code


def run_steps(target: str, steps: Sequence[Sequence[str]]) -> int:
    for cmd in steps:
        code = run(target, cmd)
        if code != 0:
            return code
    return 0


def compose(*args: str) -> list[str]:
    return ["docker", "compose", *args]


FIXTURE_ENV = {"CASSANDRA_KEYSPACE": "ecommerce_fixture"}  # D-25: the fixture path never touches the lake keyspace


def in_runner(*args: str, env: dict[str, str] | None = None) -> list[str]:
    """Run a command in a one-shot spark-runner container (repo mounted at /app)."""
    flags = [x for k, v in (env or {}).items() for x in ("-e", f"{k}={v}")]
    return compose("run", "--rm", *flags, RUNNER, *args)


def not_implemented(target: str, task: str) -> int:
    print(f"[{target}] not implemented yet - planned in Plan 2 {task}. No action taken.", file=sys.stderr)
    return EXIT_NOT_IMPLEMENTED


def _version(cmd: Sequence[str]) -> str:
    resolved = _resolve(cmd)
    if resolved is None:
        return "not available"
    try:
        out = subprocess.run(resolved, capture_output=True, text=True, timeout=30)
    except (OSError, subprocess.SubprocessError) as exc:
        return f"error ({exc})"
    text = (out.stdout or out.stderr).strip().splitlines()
    return text[0] if text and out.returncode == 0 else f"error (exit {out.returncode}): {' '.join(text)[:200]}"


def _port_in_use(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.settimeout(0.5)
        return s.connect_ex(("127.0.0.1", port)) == 0


def _docker_port_owners() -> dict[int, str]:
    """Map host port -> container name for running containers (empty if Docker is unavailable)."""
    resolved = _resolve(["docker", "ps", "--format", "{{.Names}}\t{{.Ports}}"])
    if resolved is None:
        return {}
    try:
        out = subprocess.run(resolved, capture_output=True, text=True, timeout=30)
    except (OSError, subprocess.SubprocessError):
        return {}
    owners: dict[int, str] = {}
    for line in out.stdout.splitlines():
        name, _, ports = line.partition("\t")
        for mapping in ports.split(","):
            host_part = mapping.strip().split("->")[0]
            port_txt = host_part.rsplit(":", 1)[-1]
            if port_txt.isdigit():
                owners[int(port_txt)] = name
    return owners


# --------------------------------------------------------------------------- targets
def t_check(args: argparse.Namespace) -> int:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    lines: list[str] = []
    problems: list[str] = []

    def emit(text: str) -> None:
        print(text)
        lines.append(text)

    versions = {
        "python": f"{sys.version.split()[0]} ({sys.executable})",
        "docker": _version(["docker", "--version"]),
        "docker compose": _version(["docker", "compose", "version"]),
        "node": _version(["node", "--version"]),
        "npm": _version(["npm", "--version"]),
        "java (host, optional)": _version(["java", "-version"]),
        "git": _version(["git", "--version"]),
    }
    emit("== Tool versions ==")
    for name, value in versions.items():
        emit(f"{name:24} {value}")
    for required in ("docker", "docker compose", "node", "npm"):
        if versions[required].startswith(("not available", "error")):
            problems.append(f"{required} is required but {versions[required]}")

    emit("== Ports (must be free or owned by this project's containers) ==")
    owners = _docker_port_owners()
    for port, label in CHECK_PORTS.items():
        if not _port_in_use(port):
            emit(f"{port:<6} {label:20} free")
            continue
        owner = owners.get(port)
        if owner and any(h in owner.lower() for h in CONTAINER_NAME_HINTS):
            emit(f"{port:<6} {label:20} in use by our container '{owner}'")
        else:
            emit(f"{port:<6} {label:20} IN USE by {owner or 'a non-Docker process'}")
            problems.append(f"port {port} ({label}) is used by {owner or 'another process'}")

    settings = Settings.from_env()
    emit("== Effective settings (Settings.from_env) ==")
    for key in ("data_mode", "sample_name", "kafka_bootstrap_servers", "cassandra_host", "lake_warehouse", "checkpoint_root"):
        emit(f"{key:24} {getattr(settings, key)}")
    env_file = ROOT / ".env"
    emit(f"{'.env':24} {'present' if env_file.is_file() else 'absent (defaults + process env)'}")

    emit("== Result ==")
    if problems:
        for p in problems:
            emit(f"PROBLEM: {p}")
        emit("CHECK FAILED")
    else:
        emit("CHECK OK")
    log_path = LOG_DIR / f"check-{_timestamp()}.log"
    log_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"[check] log: {log_path.relative_to(ROOT)}")
    return 1 if problems else 0


def t_up(args: argparse.Namespace) -> int:
    """`up -d`, then block on each init service and require exit 0.

    `up --wait` is not used: it reports one-shot services that exit 0 as failures. The
    init services depend on the long-running ones being healthy, so their success also
    means Kafka, Cassandra and HDFS are ready.
    """
    profile = ["--profile", args.profile] if getattr(args, "profile", None) else []
    steps = [compose(*profile, "up", "-d")] + [compose("wait", svc) for svc in INIT_SERVICES]
    return run_steps("up", steps)


def t_test_unit(args: argparse.Namespace) -> int:
    unittest_cmd = ["-m", "unittest", "discover", "-s", "tests", "-p", "test_*.py", "-v"]
    if args.host:
        import os

        env = dict(os.environ)
        env["PYTHONPATH"] = str(ROOT / "src") + os.pathsep + str(ROOT)
        return run("test-unit-host", [sys.executable, *unittest_cmd], env=env)
    return run("test-unit", in_runner("python", *unittest_cmd))


def t_sample_fixture(args: argparse.Namespace) -> int:
    import os

    settings = Settings.from_env()
    env = dict(os.environ)
    env["PYTHONPATH"] = str(ROOT / "src") + os.pathsep + str(ROOT)
    return run("sample-fixture", [sys.executable, "scripts/validate_sample.py", settings.fixture_path], env=env)


def t_batch_fixture(args: argparse.Namespace) -> int:
    s = Settings.from_env()
    return run("batch-fixture", in_runner(
        "python", "-m", "adaptive_recommender.batch.run_sample", "--input", s.fixture_path, "--output", s.data_dir))


def t_seed_cassandra(args: argparse.Namespace) -> int:
    if args.gold_run_id or args.als_run_id:  # P3-T8: publish the lake's Gold + ALS runs
        if not (args.gold_run_id and args.als_run_id):
            print("[seed-cassandra] REFUSED: --gold-run-id and --als-run-id go together", file=sys.stderr)
            return 1
        return run_lake_job("seed-cassandra", "adaptive_recommender.batch.publish_serving",
                            ["--gold-run-id", args.gold_run_id, "--als-run-id", args.als_run_id,
                             *(["--truncate"] if args.truncate else []),
                             *(["--only", *args.only] if args.only else [])], full=False,
                            run_id=_timestamp())
    return run("seed-cassandra", in_runner("python", "scripts/seed_cassandra.py", env=FIXTURE_ENV))


def t_replay(args: argparse.Namespace) -> int:
    cmd = ["python", "-m", "adaptive_recommender.streaming.replay_producer", "--rate", str(args.rate)]
    if args.input:
        cmd += ["--input", args.input]
    return run("replay", in_runner(*cmd))


def t_stream_once(args: argparse.Namespace) -> int:
    """P5: replay the fixture, run the stream once (availableNow) into ecommerce_fixture, write the evidence file."""
    return run("stream-once", in_runner("python", "scripts/stream_once_fixture.py",
                                        env={**FIXTURE_ENV, "SPARK_DRIVER_MEMORY": "3g"}))


STREAM_SERVICE = "spark-stream"


def t_stream_start(args: argparse.Namespace) -> int:
    """P5-T6: start the streaming service (compose profile `stream`): both intent queries + DLQ, Spark UI :4050."""
    import os

    env = dict(os.environ)
    env["STREAM_KEYSPACE"] = "ecommerce_fixture" if args.keyspace == "fixture" else "ecommerce"
    extra = []
    if args.run_id:
        extra += ["--run-id", args.run_id, "--checkpoint-run", args.run_id]
    if args.starting_offsets:
        extra += ["--starting-offsets", args.starting_offsets]
    if getattr(args, "watermark", None):
        env["STREAM_WATERMARK"] = args.watermark  # via env: STREAM_ARGS is split by the shell without quote handling
    env["STREAM_ARGS"] = " ".join(extra)
    return run("stream-start", compose("--profile", "stream", "up", "-d", "--no-deps", STREAM_SERVICE), env=env)


def t_stream_stop(args: argparse.Namespace) -> int:
    """Stop and remove the streaming service container (checkpoints stay on HDFS)."""
    code = run("stream-stop", compose("--profile", "stream", "stop", STREAM_SERVICE))
    return code or run("stream-stop", compose("--profile", "stream", "rm", "-f", STREAM_SERVICE))


def t_stream_lag(args: argparse.Namespace) -> int:
    """P5-T5: sample per-query lag (latest offset - processed end offset) every few seconds."""
    return run("stream-lag", in_runner("python", "-m", "adaptive_recommender.streaming.lag", "--interval",
                                       str(args.interval), "--duration", str(args.duration)))


PERSONA_FILE = "evidence/e2e/persona-20261130T085535Z.json"


def t_e2e(args: argparse.Namespace) -> int:
    """P5-T9 / D-26: e2e v2 from a clean start, `--passes` times in a row.

    Each pass: `down` (never `-v`) -> `up` -> streaming service with a NEW run_id (fresh checkpoint dir, latest offsets) ->
    `scripts/run_e2e.py` (removes only its own persona/session rows) -> stream summary -> `stream-stop`. docker stats are
    sampled during the pass and summarized in evidence/batch/resources-e2e-v2-<run_id>.json.
    """
    import json
    import threading
    import time

    from adaptive_recommender.common.docker_stats import peaks_from_file

    keyspace = "fixture" if args.keyspace == "fixture" else "lake"
    if not (ROOT / PERSONA_FILE).is_file():
        code = run("e2e", in_runner("python", "scripts/pick_persona.py"))
        if code != 0:
            return code
    results = []
    for n in range(1, args.passes + 1):
        run_id = _timestamp()
        print(f"[e2e] pass {n}/{args.passes} run_id={run_id}", flush=True)
        stats_path = EVIDENCE_BATCH / f"docker-stats-e2e-v2-{run_id}.txt"
        code = run("e2e", compose("down"))  # D-26: never -v
        code = code or t_up(argparse.Namespace(profile=None))
        code = code or t_stream_start(argparse.Namespace(keyspace=keyspace, run_id=run_id, starting_offsets=None))
        stop = threading.Event()
        sampler = threading.Thread(target=_sample_docker_stats, daemon=True,
                                   args=(stop, 10.0, 5.0, stats_path, f"e2e-v2 {run_id}"))
        sampler.start()
        started = time.monotonic()
        try:
            code = code or run("e2e", in_runner("python", "scripts/run_e2e.py", "--run-id", run_id, "--persona", PERSONA_FILE))
        finally:
            stop.set()
            sampler.join(timeout=30)
        wall = round(time.monotonic() - started, 1)
        run("e2e", in_runner("python", "scripts/summarize_stream.py", "--run-id", run_id))
        t_stream_stop(argparse.Namespace())
        peaks = peaks_from_file(stats_path)
        resources = {"target": "e2e-v2", "run_id": run_id, "exit_code": code, "wall_seconds": wall, "keyspace": keyspace,
                     "stream_driver_memory": "3g", "docker_stats": {"path": stats_path.relative_to(ROOT).as_posix(), **peaks},
                     "evidence": f"evidence/commands/e2e-v2-{run_id}.txt",
                     "stream_summary": f"evidence/batch/stream-summary-{run_id}.json",
                     "recorded_at_utc": datetime.now(timezone.utc).isoformat()}
        (EVIDENCE_BATCH / f"resources-e2e-v2-{run_id}.json").write_text(json.dumps(resources, indent=2) + chr(10), encoding="utf-8")
        results.append((run_id, code))
        print(f"[e2e] pass {n} exit {code}; peak total {peaks.get('max_simultaneous_total_gib')} GiB", flush=True)
        if code != 0:
            break
    ok = all(c == 0 for _, c in results) and len(results) == args.passes
    print(f"[e2e] {'PASSED' if ok else 'FAILED'} {args.passes} pass(es): {results}")
    return 0 if ok else 1


def t_replay_load(args: argparse.Namespace) -> int:
    """P5 bounded-state evidence: replay the S10 November export for `--minutes` through `session_intent_replay` while the
    live query runs, optionally click in a real browser mid-run (`--ui`), sampling docker stats and per-query lag.

    Runs against the FIXTURE keyspace (D-25/D-26: the lake `session_intent_v2` may only lose e2e persona rows, so millions
    of replay window rows must not go there; fixture rows are truncated first). Results: evidence/batch/
    resources-replay-load-<run_id>.json, stream-summary-<run_id>.json, docker-stats-..., lag samples.
    """
    import json
    import os
    import threading
    import time

    from adaptive_recommender.common.docker_stats import peaks_from_file

    run_id = _timestamp()
    stats_path = EVIDENCE_BATCH / f"docker-stats-replay-load-{run_id}.txt"
    seconds = int(args.minutes * 60)
    limit = int(args.rate * seconds)
    t_stream_stop(argparse.Namespace())  # a plain `down` leaves profile-scoped containers running
    steps = [
        run("replay-load", compose("down")),  # never -v (D-26)
        t_up(argparse.Namespace(profile=None)),
    ]
    if any(steps):
        return 1
    run("replay-load", ["docker", "exec", "adaptive-recommender-cassandra", "cqlsh", "-e",
                        "TRUNCATE ecommerce_fixture.session_intent_v2"])  # fixture keyspace only
    if t_stream_start(argparse.Namespace(keyspace="fixture", run_id=run_id, starting_offsets=None)) != 0:
        return 1
    run("replay-load", ["docker", "rm", "-f", "p5-api"])
    run("replay-load", compose("run", "-d", "--name", "p5-api", "-p", "8000:8000", "-e", "CASSANDRA_KEYSPACE=ecommerce_fixture",
                                "-e", "API_PRODUCE_TO_KAFKA=true", RUNNER, "uvicorn", "api.main:app", "--host", "0.0.0.0",
                                "--port", "8000"))
    time.sleep(args.warmup)  # stream start-up (Spark + connector) before the first events
    stop = threading.Event()
    sampler = threading.Thread(target=_sample_docker_stats, daemon=True,
                               args=(stop, 10.0, 2.0, stats_path, f"replay-load {run_id}"))
    sampler.start()
    started = time.monotonic()
    replay = subprocess.Popen(compose("run", "--rm", RUNNER, "python", "-m", "adaptive_recommender.streaming.replay_producer",
                                      "--input", "data/generated/replay/S10", "--rate", str(args.rate), "--limit", str(limit),
                                      "--workers", "1", "--progress-jsonl", f"data/generated/metrics/stream_progress/{run_id}.jsonl",
                                      "--drops-wait", "20"),
                              stdout=open(ROOT / "evidence" / "logs" / f"replay-load-producer-{run_id}.log", "w"),
                              stderr=subprocess.STDOUT)
    lag = subprocess.Popen(compose("run", "--rm", RUNNER, "python", "-m", "adaptive_recommender.streaming.lag",
                                   "--progress", f"data/generated/metrics/stream_progress/{run_id}.jsonl",
                                   "--interval", "10", "--duration", str(seconds + 150), "--run-id", run_id),
                           stdout=open(ROOT / "evidence" / "logs" / f"replay-load-lag-{run_id}.log", "w"), stderr=subprocess.STDOUT)
    ui_code = None
    live_code = None
    if args.live_clicks:  # no browser: POST live events through the API and poll, while the replay loads the stream
        time.sleep(min(seconds / 4, 40))
        live_code = run("replay-load", in_runner("python", "scripts/live_under_replay.py", "--run-id", run_id, "--clicks",
                                                 str(args.live_clicks), "--interval", str(args.live_interval), env=FIXTURE_ENV))
    if args.ui:
        time.sleep(min(seconds / 2, 240))  # mid-run click in a real browser
        env = dict(os.environ)
        ui_code = run("replay-load", ["node", "scripts/ui-latency-screenshot.mjs", "--persona", "user-1", "--out",
                                      "../evidence/screenshots/replay-load"], cwd=ROOT / "web", env=env)
    replay_code = replay.wait()
    time.sleep(args.settle)  # window + watermark must pass so the state can drain
    stop.set()
    sampler.join(timeout=30)
    lag.wait(timeout=300)
    run("replay-load", in_runner("python", "scripts/summarize_stream.py", "--run-id", run_id))
    t_stream_stop(argparse.Namespace())
    run("replay-load", ["docker", "rm", "-f", "p5-api"])
    peaks = peaks_from_file(stats_path)
    resources = {"target": "replay-load", "run_id": run_id, "keyspace": "ecommerce_fixture", "minutes": args.minutes,
                 "rate_per_s_requested": args.rate, "events_limit": limit, "producer_exit_code": replay_code,
                 "ui_run_exit_code": ui_code, "live_clicks_exit_code": live_code, "wall_seconds": round(time.monotonic() - started, 1),
                 "stream_driver_memory": "3g", "docker_stats": {"path": stats_path.relative_to(ROOT).as_posix(), **peaks},
                 "stream_summary": f"evidence/batch/stream-summary-{run_id}.json",
                 "lag_samples": f"data/generated/metrics/stream_lag/{run_id}.jsonl",
                 "producer_manifest_dir": "data/generated/manifests", "producer_log": f"evidence/logs/replay-load-producer-{run_id}.log",
                 "recorded_at_utc": datetime.now(timezone.utc).isoformat()}
    (EVIDENCE_BATCH / f"resources-replay-load-{run_id}.json").write_text(json.dumps(resources, indent=2) + chr(10), encoding="utf-8")
    print(f"[replay-load] run_id={run_id} producer exit {replay_code}; peak total {peaks.get('max_simultaneous_total_gib')} GiB")
    return 0 if replay_code == 0 else 1


def t_eval(args: argparse.Namespace) -> int:
    """P6: offline evaluation stage in the spark-runner (driver 4g, Kafka and Cassandra stopped: not needed)."""
    run("eval", compose("stop", "kafka", "cassandra"))
    job = ["--stage", args.stage]
    if args.config:
        job += ["--config", args.config]
    if args.test_label:
        job += ["--test-label", args.test_label]
    return run_lake_job("eval", "adaptive_recommender.evaluation.run_eval", job, full=False, run_id=_timestamp())


BATCH_BENCHES = {"b1": "adaptive_recommender.bench.b1_storage", "b2": "adaptive_recommender.bench.b2_join",
                 "b3": "adaptive_recommender.bench.b3_cache"}


def write_bench_host_info(suite_id: str, stopped: Sequence[str]) -> Path:
    """Host facts the container cannot see (OS, CPU, RAM, Docker limit, git state, free memory) for the bench harness."""
    import json
    import os
    import platform

    def ps(expr: str) -> str:
        try:
            return subprocess.run(["powershell", "-NoProfile", "-Command", expr], capture_output=True, text=True, timeout=30).stdout.strip()
        except (OSError, subprocess.SubprocessError):
            return ""

    def git(*a: str) -> str:
        try:
            return subprocess.run(["git", *a], capture_output=True, text=True, cwd=ROOT, timeout=30).stdout.strip()
        except (OSError, subprocess.SubprocessError):
            return ""

    docker_mem = subprocess.run(["docker", "info", "--format", "{{.MemTotal}} {{.NCPU}}"], capture_output=True, text=True).stdout.split()
    ram = ps("[math]::Round((Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory/1GB,1)")
    info = {"host_os": f"{platform.system()} {platform.release()} ({platform.version()})", "cpu": ps("(Get-CimInstance Win32_Processor | Select-Object -First 1).Name") or platform.processor(),
            "logical_cores": os.cpu_count(), "ram_gb": float(ram) if ram else None,
            "docker_mem_limit_gb": round(int(docker_mem[0]) / 1024 ** 3, 2) if docker_mem else None, "docker_cpus": int(docker_mem[1]) if len(docker_mem) > 1 else None,
            "git_commit": git("rev-parse", "HEAD") or "unknown", "worktree_dirty": bool(git("status", "--porcelain")),
            "services_stopped": list(stopped), "host_free_memory_mb_at_start": host_free_memory_mb(), "created_at": datetime.now(timezone.utc).isoformat()}
    path = ROOT / "data" / "generated" / "bench" / f"host-{suite_id}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(info, indent=2) + chr(10), encoding="utf-8")
    return path


def attach_bench_resources(bench: str, suite_id: str, target: str) -> None:
    """After a bench job: add the host free-memory / docker-stats samples of its resources JSON to every result file of the suite."""
    import json

    from adaptive_recommender.bench import harness

    res = EVIDENCE_BATCH / f"resources-{target}-{suite_id}.json"
    if not res.is_file():
        return
    resources = json.loads(res.read_text(encoding="utf-8"))
    resources["path"] = res.relative_to(ROOT).as_posix()
    for f in sorted((ROOT / "evidence" / "benchmarks" / bench).glob(f"{suite_id}-*.json")):
        harness.attach_host_resources(f, resources)


def t_bench(args: argparse.Namespace) -> int:
    if args.name == "producer-ceiling":
        return run("bench producer-ceiling", in_runner("python", "scripts/bench_producer_ceiling.py"))
    if args.name in BATCH_BENCHES:
        stopped = ("kafka", "cassandra", STREAM_SERVICE)
        run(f"bench {args.name}", compose("--profile", "stream", "stop", *stopped))  # batch benchmarks: nothing else heavy runs
        suite = _timestamp()
        write_bench_host_info(suite, stopped)
        job = ["--reps", str(args.reps)] + (["--only", args.only] if args.only else []) + (["--rebuild-flat"] if args.rebuild_flat and args.name == "b1" else [])
        target = f"bench-{args.name}"
        code = run_lake_job(target, BATCH_BENCHES[args.name], job, full=False, run_id=suite)
        attach_bench_resources(args.name, suite, target)
        return code
    if args.name in ("b5", "b7"):
        cmd = [sys.executable, "scripts/bench_stream.py", args.name]
        if args.name == "b5":
            cmd += ["--rates", args.rates] + (["--try-20k"] if args.try_20k else []) + (["--first-run", args.first_run] if args.first_run else [])
        else:
            cmd += ["--watermarks", args.watermarks]
        return run(f"bench {args.name}", cmd)
    return not_implemented(f"bench {args.name}", "P7")


def t_recovery(args: argparse.Namespace) -> int:
    """P8: recovery tests R1-R5 (host-side orchestration: docker kill/stop, timing, evidence/recovery/<name>-<run_id>.json + .md)."""
    return run(f"recovery {args.name}", [sys.executable, "scripts/recovery.py", args.name, *args.extra])


def t_deploy(args: argparse.Namespace) -> int:
    """P9: kind smoke deployment (host-side orchestration in scripts/deploy_smoke.py)."""
    cmd = {"deploy-smoke": ["up"] + (["--skip-build"] if getattr(args, "skip_build", False) else []), "deploy-down": ["down"], "export-seed": ["export-seed"]}[args.target]
    return run(args.target, [sys.executable, "scripts/deploy_smoke.py", *cmd])


def t_airflow(args: argparse.Namespace) -> int:
    """P11-T2 (D-36): Airflow demo (compose profile `airflow`; host-side orchestration in scripts/airflow_demo.py)."""
    cmd = {"airflow-up": "up", "airflow-check": "import-check", "airflow-run": "run", "airflow-down": "down"}[args.target]
    return run(args.target, [sys.executable, "scripts/airflow_demo.py", cmd])


def t_summarize_bench(args: argparse.Namespace) -> int:
    return run("summarize-bench", [sys.executable, "-m", "adaptive_recommender.bench.summarize"], env={**__import__("os").environ, "PYTHONPATH": str(ROOT / "src")})


def t_api_sample(args: argparse.Namespace) -> int:
    return run("api-sample", in_runner("python", "scripts/run_api_sample.py"))


E2E_EVIDENCE = "evidence/commands/e2e-fixture.txt"
DOCKER_STATS_EVIDENCE = ROOT / "evidence" / "commands" / "docker-stats-e2e.txt"


def _sample_docker_stats(stop, interval: float = 10.0, first_delay: float = 20.0,
                         path: Path = DOCKER_STATS_EVIDENCE, label: str = "e2e-fixture", on_sample=None) -> None:
    """Append `docker stats --no-stream` snapshots to ``path`` until ``stop`` is set.

    ``on_sample(out)`` (optional) runs after every snapshot, e.g. the P3 disk guard.
    """
    fmt = "table {{.Name}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.MemPerc}}"
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as out:
        out.write(f"# docker stats --no-stream --format \"{fmt}\" sampled during {label} "
                  f"(every {interval:.0f}s after {first_delay:.0f}s)\n")
        wait = first_delay
        while not stop.wait(wait):
            proc = subprocess.run(["docker", "stats", "--no-stream", "--format", fmt],
                                  capture_output=True, text=True, encoding="utf-8", errors="replace")
            out.write(f"\n## {datetime.now(timezone.utc).isoformat()}\n{proc.stdout}")
            if on_sample is not None:
                on_sample(out)
            out.flush()
            wait = interval


def t_e2e_fixture(args: argparse.Namespace) -> int:
    """up (+ init services) -> fixture batch -> G2 e2e (seed, Kafka, stream, API checks), all in containers."""
    import threading

    s = Settings.from_env()
    code = t_up(argparse.Namespace(profile=None))
    if code != 0:
        return code
    code = run("e2e-fixture", in_runner("python", "-m", "adaptive_recommender.batch.run_sample",
                                        "--input", s.fixture_path, "--output", s.data_dir))
    if code != 0:
        return code
    stop = threading.Event()
    sampler = threading.Thread(target=_sample_docker_stats, args=(stop,), daemon=True)
    sampler.start()
    try:
        code = run("e2e-fixture", in_runner("python", "scripts/run_g2_e2e.py", "--evidence-path", E2E_EVIDENCE,
                                            env=FIXTURE_ENV))
    finally:
        stop.set()
        sampler.join(timeout=30)
    print(f"[e2e-fixture] docker stats: {DOCKER_STATS_EVIDENCE.relative_to(ROOT)}")
    return code


HDFS_RAW_EVIDENCE = ROOT / "evidence" / "dataset" / "hdfs-raw.txt"
RAW_FILES_JSON = ROOT / "evidence" / "dataset" / "raw-files.json"
PROFILE_STATS_EVIDENCE = ROOT / "evidence" / "dataset" / "docker-stats-profile.txt"
PROFILE_DRIVER_MEMORY_DEFAULT = "4g"  # REVIEW-P1-1 C1
PROFILE_DRIVER_MEMORY_MAX_GB = 5
_FSCK_KEEP = ("PUT ", "== ", "Found ", "-rw", "Status:", " Total", " Number of", " Default replication",
              " Average block", " Minimally", " Under-replicated", " Mis-replicated", " Missing", " Corrupt",
              " Blocks queued", "The filesystem", "HDFS_SHA256", "FSCK started", "FSCK ended", "Connecting to")


def t_hdfs_put_raw(args: argparse.Namespace) -> int:
    """P2-T2: put data/raw/*.csv into HDFS /raw/rees46, then verify sha256 re-read from HDFS."""
    import json

    from adaptive_recommender.common.dataset_checks import compare_checksums, parse_hdfs_put_output
    from adaptive_recommender.common.provenance import collect_provenance

    if not RAW_FILES_JSON.is_file():
        print(f"[hdfs-put-raw] {RAW_FILES_JSON.relative_to(ROOT)} missing - run `python scripts/checksum_raw.py` "
              "first (P2-T1).", file=sys.stderr)
        return 1
    raw = json.loads(RAW_FILES_JSON.read_text(encoding="utf-8"))
    started = datetime.now(timezone.utc)
    code = run("hdfs-put-raw", compose("--profile", "hdfs-put", "run", "--rm", "hdfs-put"))
    finished = datetime.now(timezone.utc)
    log_path = LAST_LOG["hdfs-put-raw"]
    output = log_path.read_text(encoding="utf-8", errors="replace")
    parsed = parse_hdfs_put_output(output)
    settings = Settings.from_env()
    rows = compare_checksums(raw["files"], parsed, replication=settings.hdfs_replication)
    ok = code == 0 and bool(rows) and parsed["fsck_healthy"] is True and all(
        r["sha256_match"] and r["bytes_match"] and r["replication_ok"] and r["all_blocks_live"] for r in rows)

    summary = [
        "== verification (local data/raw vs HDFS /raw/rees46)",
        "name | bytes local | bytes hdfs | replication | blocks | all blocks live | sha256 local | sha256 hdfs | result",
    ]
    for r in rows:
        summary.append(f"{r['name']} | {r['local_bytes']} | {r['hdfs_bytes']} | {r['replication']} | {r['blocks']} | "
                       f"{r['all_blocks_live']} | {r['local_sha256']} | {r['hdfs_sha256']} | "
                       f"{'MATCH' if r['sha256_match'] else 'MISMATCH'}")
    summary.append(f"fsck HEALTHY: {parsed['fsck_healthy']}")
    summary.append(f"HDFS RAW {'OK' if ok else 'FAILED'}")
    lines = [
        f"# hdfs-put-raw (P2-T2) {finished.isoformat()}",
        f"provenance: {json.dumps(collect_provenance(ROOT))}",
        f"command: docker compose --profile hdfs-put run --rm hdfs-put (exit {code}); "
        f"runtime {round((finished - started).total_seconds())} s",
        f"local checksums: {RAW_FILES_JSON.relative_to(ROOT).as_posix()} (generated {raw.get('generated_at_utc')})",
        "",
        *summary,
        "",
        "== container output (put, ls -h, stat, fsck per-file and summary lines; per-block lines omitted)",
    ]
    lines += [ln for ln in output.splitlines()
              if ln.startswith(_FSCK_KEEP) or ln.startswith("/raw/") or (ln[:1].isdigit() and "len=" not in ln)]
    lines.append(f"(full log incl. block lines: {log_path.relative_to(ROOT).as_posix()}, git-ignored)")
    HDFS_RAW_EVIDENCE.parent.mkdir(parents=True, exist_ok=True)
    HDFS_RAW_EVIDENCE.write_text("\n".join(lines) + "\n", encoding="utf-8")
    HDFS_RAW_EVIDENCE.with_suffix(".json").write_text(json.dumps({
        "generated_by": "scripts/tasks.py hdfs-put-raw", "generated_at_utc": finished.isoformat(),
        "exit_code": code, "runtime_seconds": round((finished - started).total_seconds()),
        "fsck_healthy": parsed["fsck_healthy"], "rows": rows, "ok": ok,
        "provenance": collect_provenance(ROOT)}, indent=2) + "\n", encoding="utf-8")
    print("\n".join(summary))
    print(f"[hdfs-put-raw] evidence: {HDFS_RAW_EVIDENCE.relative_to(ROOT)}")
    return 0 if ok else 1


def memory_gb(mem: str) -> float:
    """'4g' -> 4.0, '512m' -> 0.5 (Spark memory string)."""
    mem = mem.strip().lower()
    units = {"t": 1024.0, "g": 1.0, "m": 1 / 1024, "k": 1 / 1024 ** 2}
    return float(mem[:-1]) * units[mem[-1]] if mem[-1] in units else float(mem) / 1024 ** 3


def t_profile(args: argparse.Namespace) -> int:
    """P2-T3: dataset profile in spark-runner with docker stats sampled every 30 s."""
    import os
    import threading

    mem = os.environ.get("SPARK_DRIVER_MEMORY") or PROFILE_DRIVER_MEMORY_DEFAULT
    if memory_gb(mem) > PROFILE_DRIVER_MEMORY_MAX_GB:
        print(f"[profile] SPARK_DRIVER_MEMORY={mem} exceeds {PROFILE_DRIVER_MEMORY_MAX_GB}g (REVIEW-P1-1 C1).",
              file=sys.stderr)
        return 1
    cmd = ["python", "-m", "adaptive_recommender.batch.profile_dataset"]
    if args.month:
        cmd += ["--month", args.month]
    if args.merge:
        cmd += ["--merge", *args.merge]
    if args.run_id:
        cmd += ["--run-id", args.run_id]
    stop = threading.Event()
    sampler = threading.Thread(target=_sample_docker_stats, daemon=True,
                               args=(stop, 30.0, 15.0, PROFILE_STATS_EVIDENCE, f"profile {' '.join(cmd[3:])}"))
    sampler.start()
    try:
        # Settings reach the container only via -e (the service has no env_file).
        code = run("profile", compose("run", "--rm", "-e", f"SPARK_DRIVER_MEMORY={mem}", RUNNER, *cmd))
    finally:
        stop.set()
        sampler.join(timeout=60)
    print(f"[profile] docker stats: {PROFILE_STATS_EVIDENCE.relative_to(ROOT)}")
    return code


# --------------------------------------------------------------------------- P3 lake jobs
EVIDENCE_BATCH = ROOT / "evidence" / "batch"
LAKE_FULL_SERVICES_STOPPED = ("cassandra", "kafka")  # REVIEW-P2-1 P2-C2: free RAM for FULL jobs
LAKE_FULL_MIN_PARTITIONS = 200
LAKE_MAX_DRIVER_GB = 5
DISK_MIN_FREE_GIB = 15.0


def disk_free_gib(path: Path = ROOT) -> float:
    return round(shutil.disk_usage(str(path)).free / 1024 ** 3, 2)


def lake_job_settings(full: bool, environ: dict[str, str]) -> tuple[str, int]:
    """Driver memory and shuffle partitions for a lake job (P2-C2: driver <= 5g, FULL >= 200)."""
    mem = environ.get("SPARK_DRIVER_MEMORY") or ("5g" if full else "4g")
    parts = int(environ.get("SPARK_SHUFFLE_PARTITIONS") or (LAKE_FULL_MIN_PARTITIONS if full else 64))
    if memory_gb(mem) > LAKE_MAX_DRIVER_GB:
        raise ValueError(f"SPARK_DRIVER_MEMORY={mem} exceeds {LAKE_MAX_DRIVER_GB}g (P2-C2)")
    if full and parts < LAKE_FULL_MIN_PARTITIONS:
        raise ValueError(f"SPARK_SHUFFLE_PARTITIONS={parts} < {LAKE_FULL_MIN_PARTITIONS} for a FULL job (P2-C2)")
    return mem, parts


def host_free_memory_mb() -> int | None:
    """Free physical memory of the host in MB (Windows); None if it cannot be read."""
    try:
        out = subprocess.run(["powershell", "-NoProfile", "-Command",
                              "[math]::Round((Get-CimInstance Win32_OperatingSystem).FreePhysicalMemory/1024)"],
                             capture_output=True, text=True, timeout=20)
        return int(out.stdout.strip())
    except (OSError, ValueError, subprocess.SubprocessError):
        return None


def run_lake_job(target: str, module: str, job_args: Sequence[str], *, full: bool, run_id: str,
                 pass_run_id: bool = True) -> int:
    """Run a P3 Spark job in spark-runner with the P2-C2 guards and resource evidence.

    FULL jobs stop Cassandra and Kafka first (restart with `tasks.py up`). docker stats is
    sampled every 30 s; free space on the repo drive is recorded before/after and checked
    on every sample - below DISK_MIN_FREE_GIB the job container is stopped.
    """
    import json
    import os
    import threading
    import time

    from adaptive_recommender.common.docker_stats import peaks_from_file

    try:
        mem, parts = lake_job_settings(full, dict(os.environ))
    except ValueError as exc:
        print(f"[{target}] REFUSED: {exc}", file=sys.stderr)
        return 1
    free_before = disk_free_gib()
    mem_before = host_free_memory_mb()
    min_mem = [mem_before]
    if free_before < DISK_MIN_FREE_GIB:
        print(f"[{target}] REFUSED: only {free_before} GiB free on the repo drive (< {DISK_MIN_FREE_GIB}).",
              file=sys.stderr)
        return 1
    if full:
        code = run(target, compose("stop", *LAKE_FULL_SERVICES_STOPPED))
        if code != 0:
            return code
    name = f"p3-{target}-{run_id}".lower()
    stats_path = EVIDENCE_BATCH / f"docker-stats-{target}-{run_id}.txt"
    low_disk: list[float] = []
    min_free = [free_before]

    def guard(out) -> None:
        free = disk_free_gib()
        min_free[0] = min(min_free[0], free)
        mem = host_free_memory_mb()
        if mem is not None and (min_mem[0] is None or mem < min_mem[0]):
            min_mem[0] = mem
        out.write(f"# disk free (repo drive): {free} GiB\n")
        if free < DISK_MIN_FREE_GIB and not low_disk:
            low_disk.append(free)
            out.write(f"# DISK GUARD: {free} GiB < {DISK_MIN_FREE_GIB} GiB -> docker stop {name}\n")
            subprocess.run(["docker", "stop", name], capture_output=True)

    stop = threading.Event()
    sampler = threading.Thread(target=_sample_docker_stats, daemon=True,
                               args=(stop, 30.0, 15.0, stats_path, f"{target} {' '.join(job_args)}", guard))
    # Detached and without --rm: a host-side kill of this wrapper must not lose the job's output or
    # exit code. Recover with `docker logs <name>` / `docker wait <name>`; the wrapper removes the
    # container only after it has saved the log (evidence/batch/container-<target>-<run_id>.log).
    cmd = compose("run", "-d", "--name", name, "-e", f"SPARK_DRIVER_MEMORY={mem}",
                  "-e", f"SPARK_SHUFFLE_PARTITIONS={parts}", RUNNER, "python", "-m", module, *job_args,
                  *(["--run-id", run_id] if pass_run_id else []))
    container_log = EVIDENCE_BATCH / f"container-{target}-{run_id}.log"
    started = time.monotonic()
    sampler.start()
    try:
        code = run(target, cmd)
        print(f"[{target}] container {name} started detached; recover with: docker logs {name} / docker wait {name}",
              flush=True)
        if code == 0:
            code = _follow_container(name, container_log)
    finally:
        stop.set()
        sampler.join(timeout=60)
    runtime = round(time.monotonic() - started, 1)
    free_after = disk_free_gib()
    resources = {
        "target": target, "run_id": run_id, "command": format_command(cmd), "exit_code": code,
        "wall_seconds": runtime, "full_data_job": full, "driver_memory": mem, "shuffle_partitions": parts,
        "services_stopped_before": list(LAKE_FULL_SERVICES_STOPPED) if full else [],
        "disk_free_gib": {"before": free_before, "after": free_after, "min_during": min(min_free[0], free_after),
                          "guard_threshold": DISK_MIN_FREE_GIB, "guard_triggered": bool(low_disk),
                          "drive": str(Path(ROOT).anchor)},
        "docker_stats": {"path": stats_path.relative_to(ROOT).as_posix(), **peaks_from_file(stats_path, name)},
        "host_free_memory_mb": {"before": mem_before, "after": host_free_memory_mb(), "min_sampled": min_mem[0],
                                "note": "Windows free physical memory (P5-C2); samples every 30 s"},
        "log": LAST_LOG[target].relative_to(ROOT).as_posix() if target in LAST_LOG else None,
        "recorded_at_utc": datetime.now(timezone.utc).isoformat(),
    }
    res_path = EVIDENCE_BATCH / f"resources-{target}-{run_id}.json"
    res_path.write_text(json.dumps(resources, indent=2) + "\n", encoding="utf-8")
    peak = resources["docker_stats"]
    print(f"[{target}] wall {runtime} s; disk free {free_before} -> {free_after} GiB; job container peak "
          f"{peak.get('job_container_peak_gib')} GiB, max simultaneous total {peak.get('max_simultaneous_total_gib')} GiB; "
          f"resources: {res_path.relative_to(ROOT).as_posix()}")
    if low_disk:
        print(f"[{target}] STOPPED by the disk guard ({low_disk[0]} GiB free).", file=sys.stderr)
        return 1
    return code


def _follow_container(name: str, log_path: Path) -> int:
    """Stream a detached job container, wait for its exit code, save its log, then remove it."""
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with log_path.open("w", encoding="utf-8", errors="replace") as log:
        proc = subprocess.Popen(["docker", "logs", "-f", name], stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                text=True, encoding="utf-8", errors="replace")
        assert proc.stdout is not None
        for line in proc.stdout:
            sys.stdout.write(line)
            log.write(line)
        proc.wait()
    out = subprocess.run(["docker", "wait", name], capture_output=True, text=True)
    code = int(out.stdout.strip() or 1)
    subprocess.run(["docker", "rm", name], capture_output=True)
    print(f"\n[container {name}] exit {code}; log: {log_path.relative_to(ROOT).as_posix()}", flush=True)
    return code


def t_bronze(args: argparse.Namespace) -> int:
    job = ["--month", args.month] + (["--replace-source"] if args.replace_source else [])
    return run_lake_job("bronze", "adaptive_recommender.batch.build_bronze", job, full=True, run_id=_timestamp())


def t_silver(args: argparse.Namespace) -> int:
    return run_lake_job("silver", "adaptive_recommender.batch.build_silver", ["--month", args.month], full=True,
                        run_id=_timestamp())


def t_quality(args: argparse.Namespace) -> int:
    return run_lake_job("quality", "adaptive_recommender.batch.quality",
                        ["--layer", args.layer, "--run-id", args.run_id], full=args.layer == "silver",
                        run_id=f"{args.layer}-{args.run_id}-{_timestamp()}", pass_run_id=False)


def t_train_als(args: argparse.Namespace) -> int:
    """P3-T7: S10 October ALS (not a FULL job: Cassandra/Kafka are left as they are)."""
    return run_lake_job("train-als", "adaptive_recommender.batch.train_als", ["--gold-run-id", args.gold_run_id],
                        full=False, run_id=_timestamp())


def t_course_evidence(args: argparse.Namespace) -> int:
    """P3-T5/T6: course evidence + Iceberg demo on S10 October (scratch tables only)."""
    return run_lake_job("course-evidence", "adaptive_recommender.batch.course_evidence",
                        ["--gold-run-id", args.gold_run_id], full=False, run_id=_timestamp())


def t_export_replay(args: argparse.Namespace) -> int:
    """P3-T9: November S10 replay export (reads Silver, writes data/generated/replay/S10)."""
    return run_lake_job("export-replay", "adaptive_recommender.batch.export_replay", [], full=False,
                        run_id=_timestamp())


def t_cassandra_counts(args: argparse.Namespace) -> int:
    """P4: exact row counts of the lake serving tables through the Spark Cassandra connector (read-only)."""
    cmd = ["python", "scripts/cassandra_counts.py", "--keyspace", args.keyspace, "--label", args.label]
    if args.out:
        cmd += ["--out", args.out]
    return run("cassandra-counts", in_runner(*cmd))


def t_gold(args: argparse.Namespace) -> int:
    return run_lake_job("gold", "adaptive_recommender.batch.build_gold", ["--sample", args.sample],
                        full=args.sample == "FULL", run_id=_timestamp())


def _simple(target: str, cmd_factory: Callable[[argparse.Namespace], list[str]], cwd: Path = ROOT):
    def handler(args: argparse.Namespace) -> int:
        return run(target, cmd_factory(args), cwd=cwd)
    return handler


def _planned(target: str, task: str):
    def handler(args: argparse.Namespace) -> int:
        return not_implemented(target, task)
    return handler


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="tasks.py", description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="target", required=True, metavar="<target>")

    def add(name: str, handler, help_text: str) -> argparse.ArgumentParser:
        p = sub.add_parser(name, help=help_text)
        p.set_defaults(handler=handler)
        return p

    # Infrastructure
    p = add("up", t_up, "Start Compose services (default profile) and wait for the one-shot init services")
    p.add_argument("--profile", default=None, help="Extra Compose profile, e.g. stream")
    p = add("down", _simple("down", lambda a: compose("down", *(["-v"] if a.volumes else []))), "Stop Compose services")
    p.add_argument("-v", "--volumes", action="store_true", help="Also remove named volumes (destroys HDFS/Cassandra data)")
    add("ps", _simple("ps", lambda a: compose("ps")), "Show Compose service status")
    add("build", _simple("build", lambda a: compose("--profile", "runner", "build")), "Build project images")
    add("check", t_check, "Print tool versions, check ports, show effective settings")
    add("kafka-check", _simple("kafka-check", lambda a: [sys.executable, "scripts/check_kafka.py", "all"]),
        "D-15 partition counts + host<->container Kafka round trip (needs `up`; host needs kafka-python-ng)")
    add("hdfs-check", _simple("hdfs-check", lambda a: in_runner("python", "scripts/hdfs_check.py")),
        "Spark write/read probe on HDFS + live DataNode count (needs `up`)")
    add("hdfs-put-raw", t_hdfs_put_raw,
        "P2-T2: put data/raw CSVs into HDFS /raw/rees46 and verify sha256 from HDFS (needs `up`)")
    p = add("profile", t_profile, "P2-T3: REES46 profile in spark-runner -> evidence/dataset/profile-<run_id>.json")
    p.add_argument("--month", choices=("10", "11"), default=None, help="profile one month only")
    p.add_argument("--merge", nargs=2, metavar="JSON", default=None, help="merge two per-month profile JSON files")
    p.add_argument("--run-id", default=None)
    add("lake-check", _simple("lake-check", lambda a: in_runner("python", "scripts/lake_check.py")),
        "P3-T0: Iceberg (HDFS warehouse) create/insert/snapshot/time travel + Cassandra connector read (needs `up`)")
    add("cassandra-check", _simple("cassandra-check", lambda a: compose(
        "exec", "-T", "cassandra", "cqlsh", "-k", "ecommerce", "-e", "DESCRIBE TABLES")),
        "List the ecommerce tables created by cassandra-init (needs `up`)")

    # Tests and fixture path (R10)
    p = add("test-unit", t_test_unit, "Run the unit test suite in spark-runner (or --host)")
    p.add_argument("--host", action="store_true", help="Run on the host interpreter instead of the container")
    add("sample-fixture", t_sample_fixture, "Validate the JSONL fixture (host, stdlib + project code)")
    add("batch-fixture", t_batch_fixture, "Run the fixture Spark batch in spark-runner")
    p = add("seed-cassandra", t_seed_cassandra, "Seed Cassandra: fixture Gold artifacts, or the lake runs with --gold-run-id/--als-run-id (P3-T8)")
    p.add_argument("--gold-run-id", default=None)
    p.add_argument("--als-run-id", default=None)
    p.add_argument("--only", nargs="+", default=None, help="(lake mode) publish/truncate only these tables")
    p.add_argument("--truncate", action="store_true", default=False,
                   help="(lake mode) TRUNCATE exactly the 4 published tables first; default off")
    p = add("replay", t_replay, "Replay events into Kafka (fixture by default)")
    p.add_argument("--rate", type=float, default=10.0)
    p.add_argument("--input", default=None)
    add("stream-once", t_stream_once, "Run the session-intent stream once (availableNow)")
    p = add("stream-start", t_stream_start, "P5-T6: start the streaming service (profile stream; Spark UI on :4050)")
    p.add_argument("--keyspace", choices=("lake", "fixture"), default="lake")
    p.add_argument("--run-id", default=None, help="fresh checkpoint dir <CHECKPOINT_ROOT>/<id>/<query> and progress file name (D-26)")
    p.add_argument("--starting-offsets", default=None, help="earliest | latest | JSON (default latest)")
    add("stream-stop", t_stream_stop, "P5-T6: stop the streaming service")
    p = add("stream-lag", t_stream_lag, "P5-T5: per-query Kafka lag from the stream progress JSONL")
    p.add_argument("--interval", type=float, default=5.0)
    p.add_argument("--duration", type=float, default=30.0)
    add("api", _simple("api", lambda a: compose("up", "-d", "api")), "Start the API service")
    add("api-sample", t_api_sample, "Verify API endpoints against generated fixture artifacts")
    add("e2e-fixture", t_e2e_fixture, "Fixture end-to-end run (completed in P1-T7)")
    add("ui-dev", _simple("ui-dev", lambda a: ["npm", "run", "dev"], cwd=ROOT / "web"), "Vite dev server")
    add("ui-build", _simple("ui-build", lambda a: ["npm", "run", "build"], cwd=ROOT / "web"), "Vite production build")

    # P3 lakehouse jobs (spark-runner; FULL jobs stop cassandra+kafka first - restart with `up`)
    p = add("bronze", t_bronze, "P3-T1: raw CSVs (HDFS) -> lake.bronze.rees46_events (FULL; refuses a reload)")
    p.add_argument("--month", choices=("10", "11", "all"), default="all")
    p.add_argument("--replace-source", action="store_true", help="DELETE the file's rows, then append again")
    p = add("silver", t_silver, "P3-T2: Bronze month -> lake.silver.events + quality.invalid_events + Silver gate")
    p.add_argument("--month", choices=("10", "11"), required=True)
    p = add("quality", t_quality, "P3-T3: re-run the fail-closed quality gate for a run_id (exit 1 on FAIL)")
    p.add_argument("--layer", choices=("silver", "gold", "als"), required=True)
    p.add_argument("--run-id", required=True)
    p = add("gold", t_gold, "P3-T4: October Silver -> lake.gold.* for a sample (requires the Silver gate)")
    p.add_argument("--sample", choices=("S1", "S10", "FULL"), default="S10")

    p = add("train-als", t_train_als, "P3-T7: ALS grid + refit on S10 October -> MODEL_ROOT/als/<run_id> + gold.als_candidates")
    p.add_argument("--gold-run-id", required=True)

    p = add("course-evidence", t_course_evidence, "P3-T5/T6: window/pivot/joins/pruning/cache + Iceberg demo (scratch only)")
    p.add_argument("--gold-run-id", required=True)

    add("export-replay", t_export_replay, "P3-T9: Silver November S10 -> data/generated/replay/S10 (one Parquet per day)")

    p = add("cassandra-counts", t_cassandra_counts, "P4: exact row counts of the 4 lake serving tables (Spark connector)")
    p.add_argument("--keyspace", default="ecommerce")
    p.add_argument("--label", default="check")
    p.add_argument("--out", default=None)

    # Later phases: registered now so the interface is stable; they refuse to run until implemented.
    planned = {
        "evaluate": "P6",
    }
    for name, task in planned.items():
        add(name, _planned(name, task), f"(planned: {task})")
    p = add("e2e", t_e2e, "P5-T9: e2e v2 from a clean start (down without -v, up, new stream run), repeated --passes times")
    p.add_argument("--passes", type=int, default=2)
    p.add_argument("--keyspace", choices=("lake", "fixture"), default="lake")
    p = add("replay-load", t_replay_load, "P5: replay the S10 November export for N minutes under the live query (fixture keyspace), sample docker stats and lag")
    p.add_argument("--minutes", type=float, default=10.0)
    p.add_argument("--rate", type=int, default=5000, help="events per second (single worker)")
    p.add_argument("--warmup", type=int, default=60, help="seconds to wait for the stream to start before replaying")
    p.add_argument("--settle", type=int, default=150, help="seconds after the replay for window + watermark to pass")
    p.add_argument("--ui", action="store_true", help="click in a real browser (headless Edge) in the middle of the run")
    p.add_argument("--live-clicks", type=int, default=0, help="POST N live events through the API during the replay (no browser) and time click -> state")
    p.add_argument("--live-interval", type=float, default=30.0, help="seconds between the live clicks")
    p = add("eval", t_eval, "P6: offline evaluation stage (validation | grid | test); stops Kafka and Cassandra first")
    p.add_argument("--stage", choices=("validation", "grid", "test"), required=True)
    p.add_argument("--config", default=None)
    p.add_argument("--test-label", choices=("chosen", "hypothesis"), default=None, help="test stage only: each config is evaluated exactly once")
    p = add("bench", t_bench, "run benchmark <name>: producer-ceiling (P5-T4), b1, b2, b3 (P7 batch), b5, b7 (P7 streaming)")
    p.add_argument("name")
    p.add_argument("--reps", type=int, default=5)
    p.add_argument("--only", default=None, help="comma list of variants (b1: csv_q1,flat_q1,iceberg_q1,flat_q2,iceberg_q2)")
    p.add_argument("--rebuild-flat", action="store_true", help="b1: rewrite the flat Parquet copy")
    p.add_argument("--rates", default="1000,2500,5000,10000", help="b5: events/s list")
    p.add_argument("--watermarks", default="2,5,10", help="b7: watermark minutes list")
    p.add_argument("--try-20k", action="store_true", help="b5: also 20k events/s (only if 10k was stable)")
    p.add_argument("--first-run", default=None, help="b5: reuse this valid 2500/s run as independent run 1")
    add("summarize-bench", t_summarize_bench, "P7: render evidence/benchmarks/SUMMARY.md from the result JSON files")
    p = add("deploy-smoke", t_deploy, "P9: stop Compose, build images, create the kind cluster, apply manifests, smoke checks -> evidence/deploy/kind-smoke-<run_id>.txt")
    p.add_argument("--skip-build", action="store_true", help="reuse the already built images")
    add("deploy-down", t_deploy, "P9: delete the kind cluster (Compose is not restarted)")
    add("export-seed", t_deploy, "P9: copy the small fixture Gold export into deploy/k8s/seed-data (<= 5 MB)")
    add("airflow-up", t_airflow, "P11-T2: build + start Airflow (compose profile airflow, UI http://localhost:8085 admin/admin)")
    add("airflow-check", t_airflow, "P11-T2: DAG import check -> evidence/airflow/dag-import-check-<id>.txt")
    add("airflow-run", t_airflow, "P11-T2: trigger one manual daily_batch run (S10), follow it, collect logs and timings -> evidence/airflow/")
    add("airflow-down", t_airflow, "P11-T2: stop Airflow (profile airflow down, no -v)")
    p = add("recovery", t_recovery, "P8: run recovery test r1..r5 (host orchestrator scripts/recovery.py); extra options after the name")
    p.add_argument("name", choices=("r1", "r2", "r3", "r4", "r5"))
    p.add_argument("extra", nargs=argparse.REMAINDER, help="options of scripts/recovery.py <name>, e.g. --events 100000")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    # A Windows console/pipe is often cp1252: never crash while echoing child output (logs stay UTF-8).
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(errors="replace")
    load_dotenv(ROOT / ".env")  # never overrides variables already set in the process
    args = build_parser().parse_args(argv)
    return int(args.handler(args))


if __name__ == "__main__":
    raise SystemExit(main())
