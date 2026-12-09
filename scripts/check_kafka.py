#!/usr/bin/env python3
"""Kafka connectivity and topic check (Plan 2 P1-T2, D-15).

Sub-commands:
  topics   --bootstrap B         compare partition counts with D-15 (exit 1 on mismatch)
  produce  --bootstrap B         send probe messages to the DLQ topic, print JSON
                                 {"token", "topic", "partition", "offset", "count"}
  consume  --bootstrap B --token T --partition P --offset O [--count N]
                                 read N messages from that position and verify the token
  all      (run on the host)     topics via localhost:9092, then host producer -> container
                                 consumer (kafka:29092) and container producer -> host
                                 consumer; writes evidence/commands/kafka-check.txt

Probes go to the DLQ topic (1 partition) so no new topic is needed (D-15) and the
streaming job, which only reads replay/live, never sees them. Messages carry
``"probe": "kafka-check"`` so DLQ readers can ignore them.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

from adaptive_recommender.common.config import Settings, load_dotenv  # noqa: E402
from adaptive_recommender.common.kafka_topics import (  # noqa: E402
    KafkaTopicsError,
    describe_partitions,
    expected_partitions,
    partition_mismatches,
)

HOST_BOOTSTRAP = "localhost:9092"
CONTAINER_BOOTSTRAP = "kafka:29092"
EVIDENCE = ROOT / "evidence" / "commands" / "kafka-check.txt"


def _bootstrap_list(bootstrap: str) -> list[str]:
    return [s.strip() for s in bootstrap.split(",") if s.strip()]


def cmd_topics(bootstrap: str, settings: Settings) -> tuple[bool, list[str]]:
    actual = describe_partitions(bootstrap)
    expected = expected_partitions(settings)
    lines = [f"{t}: PartitionCount={actual.get(t)} (D-15 expects {n})" for t, n in expected.items()]
    bad = partition_mismatches(actual, expected)
    lines.append("TOPICS OK" if not bad else f"TOPICS MISMATCH: {bad}")
    return not bad, lines


def cmd_produce(bootstrap: str, settings: Settings, count: int) -> dict:
    from kafka import KafkaProducer

    token = uuid.uuid4().hex
    producer = KafkaProducer(bootstrap_servers=_bootstrap_list(bootstrap), acks="all",
                             value_serializer=lambda v: json.dumps(v).encode("utf-8"))
    try:
        metas = []
        for i in range(count):
            value = {"probe": "kafka-check", "token": token, "seq": i,
                     "sent_at": datetime.now(timezone.utc).isoformat(), "via": bootstrap}
            metas.append(producer.send(settings.kafka_topic_dlq, key=b"kafka-check", value=value).get(timeout=15))
        producer.flush()
    finally:
        producer.close()
    partitions = {m.partition for m in metas}
    if len(partitions) != 1:  # DLQ has one partition (D-15); anything else is a contract break
        raise KafkaTopicsError(f"probe messages landed on several partitions: {sorted(partitions)}")
    return {"token": token, "topic": settings.kafka_topic_dlq, "partition": metas[0].partition,
            "offset": min(m.offset for m in metas), "count": count}


def cmd_consume(bootstrap: str, settings: Settings, token: str, partition: int, offset: int, count: int) -> dict:
    from kafka import KafkaConsumer, TopicPartition

    tp = TopicPartition(settings.kafka_topic_dlq, partition)
    consumer = KafkaConsumer(bootstrap_servers=_bootstrap_list(bootstrap), enable_auto_commit=False,
                             consumer_timeout_ms=15000)
    try:
        consumer.assign([tp])
        consumer.seek(tp, offset)
        seen = []
        for msg in consumer:
            seen.append(json.loads(msg.value.decode("utf-8")))
            if len(seen) >= count:
                break
    finally:
        consumer.close()
    matched = sum(1 for v in seen if v.get("probe") == "kafka-check" and v.get("token") == token)
    return {"token": token, "read": len(seen), "matched": matched, "ok": matched == count}


def _container(*args: str) -> list[str]:
    return ["docker", "compose", "run", "--rm", "-T", "spark-runner", "python", "scripts/check_kafka.py", *args]


def _last_json(stdout: str) -> dict:
    for line in reversed(stdout.strip().splitlines()):
        if line.startswith("{"):
            return json.loads(line)
    raise ValueError(f"no JSON result in output:\n{stdout}")


def cmd_all(settings: Settings, count: int) -> int:
    out: list[str] = [f"# kafka-check {datetime.now(timezone.utc).isoformat()}"]

    def emit(line: str = "") -> None:
        print(line, flush=True)
        out.append(line)

    ok = True
    emit(f"## topics via host {HOST_BOOTSTRAP}")
    topics_ok, lines = cmd_topics(HOST_BOOTSTRAP, settings)
    for line in lines:
        emit(line)
    ok &= topics_ok

    emit(f"## host producer ({HOST_BOOTSTRAP}) -> container consumer ({CONTAINER_BOOTSTRAP})")
    sent = cmd_produce(HOST_BOOTSTRAP, settings, count)
    emit(f"produced: {json.dumps(sent)}")
    cmd = _container("consume", "--bootstrap", CONTAINER_BOOTSTRAP, "--token", sent["token"],
                     "--partition", str(sent["partition"]), "--offset", str(sent["offset"]), "--count", str(count))
    emit("+ " + " ".join(cmd))
    proc = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True)
    try:
        got = _last_json(proc.stdout)
    except ValueError:
        got = {"ok": False, "exit": proc.returncode, "error": proc.stderr[-800:]}
    emit(f"consumed: {json.dumps(got)}")
    ok &= bool(got.get("ok"))

    emit(f"## container producer ({CONTAINER_BOOTSTRAP}) -> host consumer ({HOST_BOOTSTRAP})")
    cmd = _container("produce", "--bootstrap", CONTAINER_BOOTSTRAP, "--count", str(count))
    emit("+ " + " ".join(cmd))
    proc = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True)
    if proc.returncode != 0:
        emit(f"container produce failed (exit {proc.returncode}): {proc.stderr[-800:]}")
        ok = False
    else:
        sent2 = _last_json(proc.stdout)
        emit(f"produced: {json.dumps(sent2)}")
        got2 = cmd_consume(HOST_BOOTSTRAP, settings, sent2["token"], sent2["partition"], sent2["offset"], count)
        emit(f"consumed: {json.dumps(got2)}")
        ok &= got2["ok"]

    emit("## result")
    emit("KAFKA CHECK OK" if ok else "KAFKA CHECK FAILED")
    EVIDENCE.parent.mkdir(parents=True, exist_ok=True)
    EVIDENCE.write_text("\n".join(out) + "\n", encoding="utf-8")
    print(f"evidence: {EVIDENCE.relative_to(ROOT)}")
    return 0 if ok else 1


def main(argv: list[str] | None = None) -> int:
    load_dotenv(ROOT / ".env")
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="cmd", required=True)
    for name in ("topics", "produce", "consume"):
        p = sub.add_parser(name)
        p.add_argument("--bootstrap", default=None, help="default: KAFKA_BOOTSTRAP_SERVERS from Settings")
        p.add_argument("--count", type=int, default=3)
        if name == "consume":
            p.add_argument("--token", required=True)
            p.add_argument("--partition", type=int, required=True)
            p.add_argument("--offset", type=int, required=True)
    sub.add_parser("all").add_argument("--count", type=int, default=3)
    args = parser.parse_args(argv)
    settings = Settings.from_env()
    try:
        if args.cmd == "all":
            return cmd_all(settings, args.count)
        bootstrap = args.bootstrap or settings.kafka_bootstrap_servers
        if args.cmd == "topics":
            ok, lines = cmd_topics(bootstrap, settings)
            print("\n".join(lines))
            return 0 if ok else 1
        if args.cmd == "produce":
            print(json.dumps(cmd_produce(bootstrap, settings, args.count)))
            return 0
        res = cmd_consume(bootstrap, settings, args.token, args.partition, args.offset, args.count)
        print(json.dumps(res))
        return 0 if res["ok"] else 1
    except KafkaTopicsError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
