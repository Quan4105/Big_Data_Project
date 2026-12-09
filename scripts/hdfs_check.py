#!/usr/bin/env python3
"""HDFS probe (Plan 2 P1-T3). Runs inside spark-runner: `python scripts/tasks.py hdfs-check`.

1. Writes ``<HDFS_URI>/tmp/probe.txt`` through Spark's Hadoop FileSystem client.
2. Reads it back with ``spark.read.text`` and compares the content.
3. Reads ``NumLiveDataNodes`` from the NameNode JMX endpoint (same number as the
   "Live Nodes" field of the UI at http://localhost:9870).
4. Lists the project directories created by ``hdfs-init``.

Writes ``evidence/commands/hdfs-check.txt``; exits 0 only if every check passed.
"""

from __future__ import annotations

import json
import sys
import urllib.request
import uuid
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

from adaptive_recommender.common.config import Settings  # noqa: E402
from adaptive_recommender.common.provenance import collect_provenance  # noqa: E402
from adaptive_recommender.common.spark import build_spark  # noqa: E402

EVIDENCE = ROOT / "evidence" / "commands" / "hdfs-check.txt"
PROJECT_DIRS = ("/raw/rees46", "/warehouse", "/checkpoints", "/models")
NAMENODE_HTTP_PORT = 9870


def live_datanodes(hdfs_uri: str) -> int:
    host = urlparse(hdfs_uri).hostname
    url = f"http://{host}:{NAMENODE_HTTP_PORT}/jmx?qry=Hadoop:service=NameNode,name=FSNamesystemState"
    with urllib.request.urlopen(url, timeout=10) as resp:
        beans = json.load(resp)["beans"]
    return int(beans[0]["NumLiveDataNodes"])


def main() -> int:
    settings = Settings.from_env()
    lines: list[str] = []

    def emit(line: str) -> None:
        print(line, flush=True)
        lines.append(line)

    emit(f"# hdfs-check {datetime.now(timezone.utc).isoformat()}")
    emit(f"provenance: {json.dumps(collect_provenance())}")
    base = settings.hdfs_uri.rstrip("/")
    probe = f"{base}/tmp/probe.txt"
    token = f"probe {uuid.uuid4().hex}"
    checks: dict[str, bool] = {}

    spark = build_spark("adaptive-recommender-hdfs-check", settings)
    try:
        jvm = spark.sparkContext._jvm
        conf = spark.sparkContext._jsc.hadoopConfiguration()
        path = jvm.org.apache.hadoop.fs.Path(probe)
        fs = path.getFileSystem(conf)

        out = fs.create(path, True)  # overwrite
        out.write(bytearray(token.encode("utf-8")))
        out.close()
        status = fs.getFileStatus(path)
        emit(f"write: {probe} bytes={status.getLen()} replication={status.getReplication()} "
             f"blocksize={status.getBlockSize()}")
        checks[f"replication == HDFS_REPLICATION ({settings.hdfs_replication})"] = (
            status.getReplication() == settings.hdfs_replication)

        read_back = [r.value for r in spark.read.text(probe).collect()]
        emit(f"read back via spark.read.text: {read_back!r}")
        checks["spark write/read round trip"] = read_back == [token]

        for d in PROJECT_DIRS:
            exists = fs.exists(jvm.org.apache.hadoop.fs.Path(f"{base}{d}"))
            emit(f"dir {d}: {'exists' if exists else 'MISSING'}")
            checks[f"dir {d}"] = bool(exists)
    finally:
        spark.stop()

    live = live_datanodes(settings.hdfs_uri)
    emit(f"NameNode JMX NumLiveDataNodes: {live}")
    checks["1 live DataNode"] = live == 1

    for name, ok in checks.items():
        emit(f"[{'PASSED' if ok else 'FAILED'}] {name}")
    passed = all(checks.values())
    emit(f"HDFS CHECK {'OK' if passed else 'FAILED'}")
    EVIDENCE.parent.mkdir(parents=True, exist_ok=True)
    EVIDENCE.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print(f"evidence: {EVIDENCE.relative_to(ROOT)}")
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
