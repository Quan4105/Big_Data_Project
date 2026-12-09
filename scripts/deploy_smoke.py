#!/usr/bin/env python3
"""P9 Kubernetes smoke deployment on kind - host-side orchestrator (D-17: kind, Cassandra + Kafka + API + web, seeded sample data).

    python scripts/deploy_smoke.py export-seed            # Gold fixture export -> deploy/k8s/seed-data (<= 5 MB)
    python scripts/deploy_smoke.py up [--skip-build]      # stop Compose, build, create the kind cluster, apply, wait, smoke checks, evidence
    python scripts/deploy_smoke.py down                   # delete the kind cluster (Compose is NOT restarted)

Evidence: `evidence/deploy/kind-smoke-<run_id>.txt` (+ `.json`). Host free memory is sampled every 10 s; below 1000 MB the run is stopped, the partial
evidence is kept and the exit code is 3 (write the WAITING FOR OWNER row). The Compose stack is stopped with `down` WITHOUT -v before the cluster
is created (the two must not run together on a 16 GB host).
"""

from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import tasks as T  # noqa: E402

ROOT = T.ROOT
KIND = ROOT / "data" / "generated" / "tools" / ("kind.exe" if sys.platform == "win32" else "kind")
CLUSTER, CONTEXT, NS = "adaptive-rec", "kind-adaptive-rec", "adaptive-rec"
K8S = ROOT / "deploy" / "k8s"
EVIDENCE = ROOT / "evidence" / "deploy"
IMAGES = {"adaptive-rec/api": ("deploy/api/Dockerfile", "api"), "adaptive-rec/web": ("deploy/web/Dockerfile", "web")}
THIRD_PARTY = ["cassandra:4.1", "apache/kafka:3.7.0"]
LOW_MB = 1000
WEB, API = "http://127.0.0.1:8080", "http://127.0.0.1:8800"
GOLD = ROOT / "data" / "generated" / "gold"
SEED = K8S / "seed-data"
SEED_TABLES = ("als_candidates", "product_stats")
SEED_LIMIT_BYTES = 5 * 1024 * 1024


def now() -> str:
    return datetime.now(timezone.utc).isoformat()


class Log:
    def __init__(self, path: Path) -> None:
        self.path = path
        path.parent.mkdir(parents=True, exist_ok=True)
        self.fh = path.open("w", encoding="utf-8", newline="\n")

    def w(self, text: str = "") -> None:
        self.fh.write(text + "\n")
        self.fh.flush()
        print(text, flush=True)

    def section(self, title: str) -> None:
        self.w()
        self.w(f"===== {title}  [{now()}]")


def sh(cmd: list[str], log: Log | None = None, timeout: int = 900, check_note: str = "") -> subprocess.CompletedProcess:
    if log:
        log.w("$ " + " ".join(str(c) for c in cmd))
    try:
        p = subprocess.run([str(c) for c in cmd], capture_output=True, text=True, timeout=timeout, encoding="utf-8", errors="replace")
    except subprocess.TimeoutExpired as e:
        p = subprocess.CompletedProcess(cmd, 124, (e.stdout or b"").decode("utf-8", "replace") if isinstance(e.stdout, bytes) else (e.stdout or ""), "TIMEOUT")
    if log:
        out = (p.stdout + p.stderr).strip()
        log.w(out[-6000:] if out else "(no output)")
        log.w(f"[exit {p.returncode}]{(' ' + check_note) if check_note else ''}")
    return p


def kubectl(*args: str, log: Log | None = None, timeout: int = 900) -> subprocess.CompletedProcess:
    return sh(["kubectl", "--context", CONTEXT, *args], log, timeout)


def git_sha() -> tuple[str, bool]:
    sha = subprocess.run(["git", "rev-parse", "--short=10", "HEAD"], capture_output=True, text=True, cwd=ROOT).stdout.strip()
    dirty = bool(subprocess.run(["git", "status", "--porcelain"], capture_output=True, text=True, cwd=ROOT).stdout.strip())
    return sha, dirty


def http(url: str, method: str = "GET", body: dict | None = None, timeout: float = 15) -> tuple[int | None, str]:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    req = urllib.request.Request(url, data=data, method=method, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", "replace")
    except Exception as e:  # noqa: BLE001
        return None, f"{type(e).__name__}: {e}"


# ------------------------------------------------------------------ export-seed
def export_seed(_: argparse.Namespace) -> int:
    missing = [t for t in SEED_TABLES if not (GOLD / t).is_dir()]
    if missing:
        print(f"Gold fixture export missing: {missing}. Run `python scripts/tasks.py batch-fixture` first.")
        return 1
    if SEED.exists():
        shutil.rmtree(SEED)
    total = 0
    for t in SEED_TABLES:
        dst = SEED / "gold" / t
        dst.mkdir(parents=True)
        for f in sorted((GOLD / t).glob("*.parquet")):
            shutil.copy2(f, dst / f.name)
            total += f.stat().st_size
    print(f"seed export: {total} bytes in {SEED} (limit {SEED_LIMIT_BYTES})")
    if total > SEED_LIMIT_BYTES:
        print("TOO LARGE: > 5 MB must be generated at deploy time, not stored in the repository")
        return 1
    return 0


def seeded_user(image: str) -> str:
    """First user of the seeded ALS candidates, read inside the API image (the host has no pyarrow)."""
    code = ("import glob,pyarrow.parquet as pq;f=sorted(glob.glob('/app/seed-data/gold/als_candidates/*.parquet'))[0];"
            "print(pq.read_table(f,columns=['user_id']).column('user_id')[0])")
    return sh(["docker", "run", "--rm", image, "python", "-c", code]).stdout.strip().splitlines()[-1]


# ------------------------------------------------------------------ up
def up(args: argparse.Namespace) -> int:
    run_id = T._timestamp()
    log = Log(EVIDENCE / f"kind-smoke-{run_id}.txt")
    abort, stop = threading.Event(), threading.Event()
    mem: list[dict] = [{"t": now(), "mb": T.host_free_memory_mb(), "phase": "before the Compose stack is stopped"}]
    steps: list[dict] = []

    def mem_loop() -> None:
        while not stop.wait(10.0):
            mb = T.host_free_memory_mb()
            mem.append({"t": now(), "mb": mb})
            if mb is not None and mb < LOW_MB and not abort.is_set():
                abort.set()
                log.w(f"ABORT: host free memory {mb} MB < {LOW_MB} MB")

    th = threading.Thread(target=mem_loop, daemon=True)
    th.start()
    sha, dirty = git_sha()
    tag = sha + ("-dirty" if dirty else "")
    log.w(f"# P9 kind smoke deployment  run_id={run_id}  commit={sha} worktree_dirty={dirty}  image tag={tag}")
    log.w(f"# host: {sys.platform}; {sh([str(KIND), 'version']).stdout.strip()}; {sh(['kubectl', 'version', '--client']).stdout.splitlines()[0] if True else ''}")
    result: dict = {"run_id": run_id, "git_commit": sha, "worktree_dirty": dirty, "image_tag": tag, "started_at": now(), "steps": steps, "acceptance": {}}

    def step(name: str, ok: bool, note: str = "") -> bool:
        steps.append({"step": name, "ok": ok, "t": now(), "note": note})
        log.w(f"--> {name}: {'OK' if ok else 'FAILED'} {note}")
        return ok and not abort.is_set()

    def finish(code: int) -> int:
        stop.set()
        th.join(timeout=15)
        vals = [m["mb"] for m in mem if m["mb"] is not None]
        result["finished_at"] = now()
        result["exit_code"] = code
        result["host_free_memory_mb"] = {"before": mem[0]["mb"], "min_sampled": min(vals) if vals else None, "after": T.host_free_memory_mb(), "samples": mem,
                                         "interval_s": 10, "stop_below_mb": LOW_MB, "aborted": abort.is_set()}
        log.section("host memory")
        log.w(f"host free memory MB before / min / after: {mem[0]['mb']} / {min(vals) if vals else None} / {result['host_free_memory_mb']['after']}")
        (EVIDENCE / f"kind-smoke-{run_id}.json").write_text(json.dumps(result, indent=2, default=str) + "\n", encoding="utf-8")
        log.w(f"evidence: {log.path.relative_to(ROOT).as_posix()}")
        return 3 if abort.is_set() else code

    if export_seed(args) != 0 or not (SEED / "gold").is_dir():
        return finish(1)

    log.section("stop the Compose stack (down WITHOUT -v) so it does not run next to kind")
    sh(["docker", "compose", "--profile", "stream", "down"], log, timeout=300)
    mem.append({"t": now(), "mb": T.host_free_memory_mb(), "phase": "after Compose down"})
    log.w(f"host free memory after Compose down: {mem[-1]['mb']} MB")

    if not args.skip_build:
        for image, (dockerfile, _) in IMAGES.items():
            log.section(f"T1 build {image}:{tag}")
            p = sh(["docker", "build", "-f", dockerfile, "-t", f"{image}:{tag}", "."], log, timeout=1500)
            if not step(f"build {image}", p.returncode == 0) :
                return finish(3 if abort.is_set() else 1)
    user = seeded_user(f"adaptive-rec/api:{tag}")
    result["seeded_user"] = user
    log.w(f"seeded user for the smoke checks: {user}")
    sizes = sh(["docker", "images", "--format", "{{.Repository}}:{{.Tag}} {{.Size}}", "adaptive-rec/*"], log)

    log.section("T2 kind cluster")
    if CLUSTER in sh([str(KIND), "get", "clusters"]).stdout.split():
        log.w("cluster already exists: deleting it first (clean smoke)")
        sh([str(KIND), "delete", "cluster", "--name", CLUSTER], log, timeout=300)
    p = sh([str(KIND), "create", "cluster", "--config", str(K8S / "kind-config.yaml"), "--wait", "180s"], log, timeout=900)
    if not step("kind create cluster", p.returncode == 0):
        return finish(3 if abort.is_set() else 1)
    for image in [*(f"{i}:{tag}" for i in IMAGES), *THIRD_PARTY]:
        p = sh([str(KIND), "load", "docker-image", image, "--name", CLUSTER], log, timeout=900)
        own = image.startswith("adaptive-rec/")
        # third-party multi-platform images can fail to import with Docker Desktop's containerd store ("content digest ... not found"):
        # the node then pulls them from the registry itself (imagePullPolicy IfNotPresent)
        if not step(f"kind load {image}", p.returncode == 0 or not own, "" if p.returncode == 0 or own else "(not loaded: the node will pull it from the registry)"):
            return finish(3 if abort.is_set() else 1)

    log.section("T3 apply manifests")
    overlay = ROOT / "data" / "generated" / "k8s-overlay"
    overlay.mkdir(parents=True, exist_ok=True)
    (overlay / "kustomization.yaml").write_text(
        "apiVersion: kustomize.config.k8s.io/v1beta1\nkind: Kustomization\nresources:\n  - ../../../deploy/k8s\nimages:\n"
        + "".join(f"  - name: {i}\n    newTag: \"{tag}\"\n" for i in IMAGES), encoding="utf-8")
    kubectl("create", "namespace", NS, log=log)
    p = kubectl("-n", NS, "create", "configmap", "cassandra-init-cql", f"--from-file=init.cql={ROOT / 'deploy' / 'cassandra' / 'init.cql'}", log=log)
    p = kubectl("apply", "-k", str(overlay), log=log)
    if not step("kubectl apply -k", p.returncode == 0):
        return finish(3 if abort.is_set() else 1)

    log.section("wait for rollout")
    ok = True
    for what in (["statefulset/cassandra", "statefulset/kafka"]):
        p = kubectl("-n", NS, "rollout", "status", what, "--timeout=600s", log=log, timeout=700)
        ok = step(f"rollout {what}", p.returncode == 0) and ok
    for job in ("cassandra-schema", "cassandra-seed", "kafka-topics"):
        p = kubectl("-n", NS, "wait", "--for=condition=complete", f"job/{job}", "--timeout=600s", log=log, timeout=700)
        ok = step(f"job {job} complete", p.returncode == 0) and ok
    for what in ("deployment/api", "deployment/web"):
        p = kubectl("-n", NS, "rollout", "status", what, "--timeout=600s", log=log, timeout=700)
        ok = step(f"rollout {what}", p.returncode == 0) and ok
    if abort.is_set():
        return finish(3)

    log.section("pods and services")
    kubectl("-n", NS, "get", "pods,svc,pvc,jobs", "-o", "wide", log=log)
    pods = kubectl("-n", NS, "get", "pods", "-o", "json").stdout
    items = json.loads(pods)["items"] if pods.strip() else []
    not_ready = [i["metadata"]["name"] for i in items if i["status"].get("phase") not in ("Running", "Succeeded")
                 or (i["status"].get("phase") == "Running" and not all(c.get("ready") for c in i["status"].get("containerStatuses", [])))]
    result["acceptance"]["all_pods_ready"] = not not_ready and bool(items)
    log.w(f"pods not ready: {not_ready or 'none'}")
    kubectl("-n", NS, "logs", "job/cassandra-seed", "--tail=20", log=log)
    kubectl("-n", NS, "logs", "job/kafka-topics", "--tail=10", log=log)

    log.section("smoke checks through the NodePorts")
    code, body = http(f"{API}/health")
    log.w(f"GET {API}/health -> {code} {body[:300]}")
    result["acceptance"]["health_200"] = code == 200
    code, body = http(f"{API}/recommendations/{user}?limit=10")
    n = len((json.loads(body).get("recommendations") or json.loads(body).get("items") or [])) if code == 200 else 0
    log.w(f"GET {API}/recommendations/{user}?limit=10 -> {code}, {n} items, body: {body[:600]}")
    result["acceptance"]["recommendations_non_empty"] = code == 200 and n > 0
    cs, cb = http(f"{API}/products?limit=5")
    log.w(f"GET {API}/products?limit=5 -> {cs} {cb[:200]}")
    ev = {"schema_version": 1, "event_id": f"k8s-smoke-{run_id}", "event_time": now(), "event_type": "view", "product_id": 1, "category_code": "electronics.smartphone",
          "user_id": user, "user_session": f"k8s-smoke-{run_id}", "event_source": "browser"}
    try:
        prods = json.loads(cb)
        plist = prods if isinstance(prods, list) else prods.get("items") or prods.get("products") or []
        if plist:
            ev["product_id"] = plist[0]["product_id"]
            ev["category_code"] = plist[0].get("category_code") or ev["category_code"]
    except (ValueError, KeyError, TypeError):
        pass
    code, body = http(f"{API}/events", "POST", ev)
    log.w(f"POST {API}/events -> {code} {body[:300]}")
    result["acceptance"]["event_accepted_202"] = code == 202
    code, body = http(f"{WEB}/")
    has_root = "id=" + chr(34) + "root" + chr(34) in body
    log.w(f"GET {WEB}/ -> {code}, {len(body)} bytes, has the React root element: {has_root}")
    result["acceptance"]["web_200"] = code == 200
    code, body = http(f"{WEB}/health")
    log.w(f"GET {WEB}/health (web -> nginx -> api Service) -> {code} {body[:200]}")
    result["acceptance"]["web_proxy_to_api_200"] = code == 200
    code, body = http(f"{WEB}/recommendations/{user}?limit=3")
    log.w(f"GET {WEB}/recommendations/{user}?limit=3 (via web proxy) -> {code} {body[:200]}")
    result["acceptance"]["web_proxy_recommendations_200"] = code == 200
    result["acceptance"]["streaming_deployment"] = "not included (D-17: Spark is not run in Kubernetes); POST /events is accepted into Kafka only, intent is not updated here"

    log.section("resources")
    st = sh(["docker", "stats", "--no-stream", "--format", "{{.Name}} {{.MemUsage}} {{.CPUPerc}}"], log)
    result["docker_stats"] = st.stdout.strip().splitlines()
    kubectl("-n", NS, "get", "pods", "-o", "custom-columns=NAME:.metadata.name,NODE:.spec.nodeName,RESTARTS:.status.containerStatuses[*].restartCount", log=log)
    result["image_sizes"] = sizes.stdout.strip().splitlines()
    good = all(v is True for k, v in result["acceptance"].items() if k != "streaming_deployment")
    log.section("verdict")
    log.w(f"acceptance: {json.dumps({k: v for k, v in result['acceptance'].items()}, indent=1)}")
    log.w("PASSED" if good and ok else "NOT PASSED")
    return finish(0 if good and ok else 1)


def down(_: argparse.Namespace) -> int:
    p = sh([str(KIND), "delete", "cluster", "--name", CLUSTER], None, timeout=300)
    print((p.stdout + p.stderr).strip())
    return p.returncode


def main() -> int:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("export-seed")
    u = sub.add_parser("up")
    u.add_argument("--skip-build", action="store_true")
    sub.add_parser("down")
    args = p.parse_args()
    return {"export-seed": export_seed, "up": up, "down": down}[args.cmd](args)


if __name__ == "__main__":
    raise SystemExit(main())
