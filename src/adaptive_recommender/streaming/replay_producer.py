"""Replay producer v2 (Plan 2 P5-T4, D-16): fast, ordered per user, with deliberate late/duplicate injection.

Input: a fixture JSONL file, a replay export directory (``manifest.json`` + ``day=DD/events.parquet``, P3-T9) or one
export slice directory (``events.parquet``). Every event is sent as the canonical event: ``schema_version`` 1, preserved
``event_time``, ``ingest_time`` set at send time, ``event_source=historical_replay``, ``event_id`` from Silver (fixtures
without one get the deterministic file/row id), Kafka key = ``user_key`` (``common/keys.py``).

Sending uses ``confluent_kafka.Producer`` (librdkafka: ``linger.ms=5``, ``batch.size=262144``, ``compression.type=lz4``,
``acks=all``, ``enable.idempotence=true``), asynchronous with delivery callbacks: no per-message ``future.get()`` or sleep.

Modes: ``--rate N`` (token bucket refilled every 10 ms, sends bursts), ``--max`` (unthrottled), ``--speedup X``
(event-time pacing compressed X times), ``--limit``, ``--workers K`` (processes; worker i takes the users with
``crc32(user_key) % K == i`` so per-user order is kept), ``--inject-late F --late-by D`` (for a deterministic fraction F
of events a copy with a new ``event_id`` and ``event_source=late_injection`` is sent once the replay's event-time cursor
is D past that event's ``event_time``; every injected id is logged), ``--duplicate-fraction F`` (same ``event_id`` sent
twice). The manifest reports sent / delivered / failed, achieved rate, a per-second send histogram, first and last
offsets per partition and, with ``--progress-jsonl``, the rows the stream dropped as late during the run
(``stateRowsDroppedByWatermark`` of ``session_intent_replay``, P5A-C4).
"""

from __future__ import annotations

import argparse
import heapq
import json
import math
import multiprocessing
import sys
import time
import zlib
from collections import Counter
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Iterable, Iterator

from adaptive_recommender.common.config import Settings
from adaptive_recommender.common.event_ids import replay_event_id
from adaptive_recommender.common.keys import kafka_key_of

PRODUCER_CONFIG = {
    "linger.ms": 5, "batch.size": 262144, "compression.type": "lz4", "acks": "all", "enable.idempotence": True,
    "queue.buffering.max.messages": 1_000_000, "queue.buffering.max.kbytes": 1_048_576,
}
CANONICAL_FIELDS = ("event_id", "event_time", "event_type", "product_id", "category_id", "category_code", "brand",
                    "price", "user_id", "user_session")
LATE_SOURCE = "late_injection"


# ------------------------------------------------------------------ events
def build_replayed_event(row: dict[str, Any], source_file: str, row_idx: int) -> dict[str, Any]:
    """Enrich a source event row with a deterministic id and the current ingest time."""
    event = dict(row)
    event.setdefault("schema_version", 1)
    if not event.get("event_id"):
        event["event_id"] = replay_event_id(source_file, row_idx)
    event["ingest_time"] = datetime.now(timezone.utc).isoformat()  # strictly the arrival (send) time
    if not event.get("event_source"):
        event["event_source"] = "historical_replay"
    return event


def _clean(value: Any) -> Any:
    if isinstance(value, float) and math.isnan(value):
        return None
    if isinstance(value, datetime):
        ts = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        return ts.astimezone(timezone.utc).isoformat()
    return value


def parse_event_time(value: Any) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=timezone.utc)
    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))


def parse_duration(text: str) -> timedelta:
    """``"15m"``, ``"90s"``, ``"2h"`` or ``"15 minutes"``."""
    t = text.strip().lower().replace(" ", "")
    for suffix, unit in (("minutes", 60), ("minute", 60), ("min", 60), ("m", 60), ("seconds", 1), ("second", 1),
                         ("sec", 1), ("s", 1), ("hours", 3600), ("hour", 3600), ("h", 3600)):
        if t.endswith(suffix):
            return timedelta(seconds=float(t[: -len(suffix)]) * unit)
    return timedelta(seconds=float(t))


def iter_source(path: Path, days: tuple[int, int] | None = None) -> Iterator[tuple[int, dict[str, Any]]]:
    """Yield ``(row_number, raw event dict)`` from a JSONL file, an export root or a slice directory."""
    path = Path(path)
    if path.is_file():
        with path.open("r", encoding="utf-8") as f:
            for idx, line in enumerate(f, start=1):
                if line.strip():
                    yield idx, json.loads(line)
        return
    import pyarrow.parquet as pq

    if (path / "events.parquet").is_file():
        files = [path / "events.parquet"]
    else:
        files = sorted(path.glob("day=*/events.parquet"))
        if days:
            files = [f for f in files if days[0] <= int(f.parent.name.split("=")[1]) <= days[1]]
    if not files:
        raise FileNotFoundError(f"no replay input found in {path}")
    idx = 0
    for file in files:
        for batch in pq.ParquetFile(file).iter_batches(batch_size=50_000, columns=[c for c in CANONICAL_FIELDS]):
            for row in batch.to_pylist():
                idx += 1
                yield idx, {k: _clean(v) for k, v in row.items() if v is not None or k in ("user_id", "category_code")}


def worker_of(user_key: str | None, workers: int) -> int:
    """Stable (crc32, not ``hash``) worker for a user: all events of a user go through one worker, in order."""
    return zlib.crc32((user_key or "").encode("utf-8")) % workers if workers > 1 else 0


def selected(event_id: str, fraction: float, salt: str) -> bool:
    """Deterministic selection of a fraction of events (same events on every run)."""
    return fraction > 0 and zlib.crc32(f"{salt}:{event_id}".encode("utf-8")) % 1_000_000 < fraction * 1_000_000


# ------------------------------------------------------------------ pacing
class TokenBucket:
    """Refilled every ``refill_s`` (10 ms); returns how many events may be sent now, so sends happen in bursts and
    the producer only sleeps when it has no tokens (never per message)."""

    def __init__(self, rate: float, clock: Callable[[], float] = time.monotonic, refill_s: float = 0.01) -> None:
        self.rate, self.clock, self.refill_s = float(rate), clock, refill_s
        self.cap = max(1.0, self.rate * 0.05)  # at most a 50 ms burst
        self.tokens = 0.0
        self.last = clock()

    def available(self) -> int:
        now = self.clock()
        elapsed = now - self.last
        if elapsed >= self.refill_s:
            self.tokens = min(self.cap, self.tokens + elapsed * self.rate)
            self.last = now
        return int(self.tokens)

    def consume(self, n: int) -> None:
        self.tokens -= n


# ------------------------------------------------------------------ senders
class DryRunSender:
    def __init__(self) -> None:
        self.messages: list[tuple[str, str | None, bytes]] = []

    def send(self, topic: str, key: str | None, value: bytes, on_delivery: Callable | None = None) -> None:
        self.messages.append((topic, key, value))

    def poll(self, timeout: float = 0.0) -> None:
        pass

    def flush(self, timeout: float = 60.0) -> int:
        return 0


class ConfluentSender:
    """Thin wrapper over ``confluent_kafka.Producer`` (asynchronous, delivery callbacks)."""

    def __init__(self, bootstrap_servers: str) -> None:
        from confluent_kafka import Producer

        self.producer = Producer({"bootstrap.servers": bootstrap_servers, **PRODUCER_CONFIG})

    def send(self, topic: str, key: str | None, value: bytes, on_delivery: Callable | None = None) -> None:
        while True:
            try:
                self.producer.produce(topic, value=value, key=key, on_delivery=on_delivery)
                return
            except BufferError:  # local queue full: serve delivery callbacks, then retry
                self.producer.poll(0.05)

    def poll(self, timeout: float = 0.0) -> None:
        self.producer.poll(timeout)

    def flush(self, timeout: float = 120.0) -> int:
        return self.producer.flush(timeout)


# ------------------------------------------------------------------ worker
@dataclass
class ReplayConfig:
    input_path: str
    topic: str
    bootstrap_servers: str = "kafka:29092"
    rate: float = 0.0  # events/s; <= 0 and not max_rate -> unthrottled (old fixture behaviour)
    max_rate: bool = False
    speedup: float = 0.0
    limit: int = 0
    workers: int = 1
    inject_late: float = 0.0
    late_by: str = "15m"
    duplicate_fraction: float = 0.0
    dry_run: bool = False
    days: tuple[int, int] | None = None
    manifest_dir: str = "data/generated/manifests"
    progress_jsonl: str | None = None
    drops_wait_s: float = 15.0
    run_id: str = ""


@dataclass
class WorkerStats:
    sent: int = 0
    delivered: int = 0
    failed: int = 0
    late_injected: int = 0
    duplicates_injected: int = 0
    per_second: Counter = field(default_factory=Counter)
    offsets: dict[int, list[int]] = field(default_factory=dict)  # partition -> [first, last]
    late_ids: list[str] = field(default_factory=list)
    first_event_id: str | None = None
    last_event_id: str | None = None
    first_event_time: str | None = None
    last_event_time: str | None = None
    errors: list[str] = field(default_factory=list)


def run_worker(cfg: ReplayConfig, index: int, sender: Any | None = None) -> WorkerStats:
    """Send this worker's share of the input. ``sender`` is injectable (tests); the default is confluent-kafka."""
    stats = WorkerStats()
    sender = sender or (DryRunSender() if cfg.dry_run else ConfluentSender(cfg.bootstrap_servers))
    source_name = Path(cfg.input_path).name
    late_by = parse_duration(cfg.late_by)
    per_worker_limit = math.ceil(cfg.limit / max(1, cfg.workers)) if cfg.limit else 0  # --limit is the total
    bucket = TokenBucket(cfg.rate) if (cfg.rate > 0 and not cfg.max_rate and cfg.speedup <= 0) else None
    pending_late: list[tuple[datetime, int, dict[str, Any]]] = []  # (release event time, tiebreak, event)
    wall0 = time.monotonic()
    first_event_time: datetime | None = None
    seq = 0

    def on_delivery(err: Any, msg: Any) -> None:
        if err is not None:
            stats.failed += 1
            if len(stats.errors) < 5:
                stats.errors.append(str(err))
            return
        stats.delivered += 1
        part, off = msg.partition(), msg.offset()
        span = stats.offsets.setdefault(part, [off, off])
        span[0], span[1] = min(span[0], off), max(span[1], off)

    def emit(event: dict[str, Any]) -> None:
        payload = dict(event)
        payload["ingest_time"] = datetime.now(timezone.utc).isoformat()
        sender.send(cfg.topic, kafka_key_of(payload), json.dumps(payload, separators=(",", ":")).encode("utf-8"),
                    on_delivery)
        stats.sent += 1
        stats.per_second[int(time.monotonic() - wall0)] += 1
        if cfg.dry_run:
            stats.delivered += 1
        if stats.sent % 1000 == 0:
            sender.poll(0)

    def wait_for_budget() -> None:
        while bucket is not None:
            n = bucket.available()
            if n >= 1:
                bucket.consume(1)
                return
            sender.poll(0)
            time.sleep(bucket.refill_s)

    def release_due(cursor: datetime | None) -> None:
        while pending_late and (cursor is None or pending_late[0][0] <= cursor):
            _, _, late_event = heapq.heappop(pending_late)
            emit(late_event)
            stats.late_injected += 1
            stats.late_ids.append(late_event["event_id"])

    for row_number, raw in iter_source(Path(cfg.input_path), cfg.days):
        event = build_replayed_event(raw, source_name, row_number)
        if worker_of(kafka_key_of(event), cfg.workers) != index:
            continue
        if per_worker_limit and stats.sent >= per_worker_limit:
            break
        t = parse_event_time(event["event_time"])
        if first_event_time is None:
            first_event_time = t
        if cfg.speedup > 0:  # event-time pacing: the event is due when its compressed event-time offset has elapsed
            due = wall0 + (t - first_event_time).total_seconds() / cfg.speedup
            while time.monotonic() < due:
                sender.poll(0)
                time.sleep(min(0.01, max(0.0, due - time.monotonic())))
        wait_for_budget()
        emit(event)
        stats.first_event_id = stats.first_event_id or event["event_id"]
        stats.last_event_id = event["event_id"]
        stats.first_event_time = stats.first_event_time or t.isoformat()
        stats.last_event_time = t.isoformat()
        if selected(event["event_id"], cfg.duplicate_fraction, "dup"):
            emit(event)  # same event_id again (deduplicated by the stream within the watermark)
            stats.duplicates_injected += 1
        if selected(event["event_id"], cfg.inject_late, "late"):
            seq += 1
            copy = dict(event)
            copy.update({"event_id": f"{event['event_id']}:late", "event_source": LATE_SOURCE})
            heapq.heappush(pending_late, (t + late_by, seq, copy))
        release_due(t)  # the cursor is now t: send the copies whose release time (event time + late_by) it has reached
    release_due(None)  # the input is exhausted: send the remaining copies
    unsent = sender.flush()
    if unsent:
        stats.errors.append(f"{unsent} messages not delivered before the flush timeout")
    return stats


# ------------------------------------------------------------------ orchestration
def _worker_entry(args: tuple[ReplayConfig, int]) -> WorkerStats:
    return run_worker(*args)


def merge(parts: Iterable[WorkerStats]) -> WorkerStats:
    total = WorkerStats()
    for p in parts:
        total.sent += p.sent
        total.delivered += p.delivered
        total.failed += p.failed
        total.late_injected += p.late_injected
        total.duplicates_injected += p.duplicates_injected
        total.per_second.update(p.per_second)
        total.late_ids.extend(p.late_ids)
        total.errors.extend(p.errors)
        for part, (lo, hi) in p.offsets.items():
            span = total.offsets.setdefault(part, [lo, hi])
            span[0], span[1] = min(span[0], lo), max(span[1], hi)
        for attr in ("first_event_id", "first_event_time"):
            if getattr(total, attr) is None:
                setattr(total, attr, getattr(p, attr))
        for attr in ("last_event_id", "last_event_time"):
            if getattr(p, attr) is not None:
                setattr(total, attr, getattr(p, attr))
    return total


def run_replay(cfg: ReplayConfig) -> dict[str, Any]:
    started_at = datetime.now(timezone.utc)
    started_clock = time.monotonic()
    run_id = cfg.run_id or started_at.strftime("%Y%m%dT%H%M%S%fZ")
    if cfg.workers > 1 and not cfg.dry_run:
        with multiprocessing.get_context("spawn").Pool(cfg.workers) as pool:
            parts = pool.map(_worker_entry, [(cfg, i) for i in range(cfg.workers)])
    else:
        parts = [run_worker(cfg, i) for i in range(max(1, cfg.workers))]
    total = merge(parts)
    elapsed = round(time.monotonic() - started_clock, 3)
    manifest: dict[str, Any] = {
        "run_id": run_id, "status": "SUCCESS" if total.sent > 0 else "EMPTY", "input_path": cfg.input_path,
        "topic": cfg.topic, "bootstrap_servers": cfg.bootstrap_servers, "dry_run": cfg.dry_run,
        "mode": "max" if cfg.max_rate else "speedup" if cfg.speedup > 0 else "rate" if cfg.rate > 0 else "unthrottled",
        "rate": cfg.rate, "speedup": cfg.speedup, "workers": cfg.workers, "limit": cfg.limit,
        "inject_late": cfg.inject_late, "late_by": cfg.late_by, "duplicate_fraction": cfg.duplicate_fraction,
        "events_sent": total.sent, "events_delivered": total.delivered, "events_failed": total.failed,
        "late_injected": total.late_injected, "duplicates_injected": total.duplicates_injected,
        "achieved_rate_per_s": round(total.delivered / elapsed, 1) if elapsed > 0 else None,
        "elapsed_seconds": elapsed,
        "send_histogram_per_second": {str(k): v for k, v in sorted(total.per_second.items())},
        "partition_offsets": {str(p): {"first": lo, "last": hi} for p, (lo, hi) in sorted(total.offsets.items())},
        "first_event_id": total.first_event_id, "last_event_id": total.last_event_id,
        "first_event_time": total.first_event_time, "last_event_time": total.last_event_time,
        "errors": total.errors[:5],
        "started_at": started_at.isoformat(), "finished_at": datetime.now(timezone.utc).isoformat(),
    }
    out_dir = Path(cfg.manifest_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    if total.late_ids:
        late_path = out_dir / f"replay-{run_id}-late-ids.jsonl"
        late_path.write_text("\n".join(json.dumps({"event_id": i}) for i in total.late_ids) + "\n", encoding="utf-8")
        manifest["late_ids_file"] = str(late_path)
    if cfg.progress_jsonl:  # P5A-C4: rows the stream dropped as late while this replay ran
        from adaptive_recommender.streaming.progress import watermark_drops_since

        time.sleep(max(0.0, cfg.drops_wait_s))
        manifest["watermark_drops"] = watermark_drops_since(cfg.progress_jsonl, started_at, "session_intent_replay")
    (out_dir / f"replay-{run_id}.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return manifest


def replay_events(input_path: Path | str, bootstrap_servers: str | None = None, topic: str | None = None,
                  rate: float = 10.0, dry_run: bool = False, manifest_dir: Path | str | None = None,
                  settings: Settings | None = None) -> dict[str, Any]:
    """Compatibility entry point (fixture replay, ``rate <= 0`` = unthrottled)."""
    settings = settings or Settings.from_env()
    path = Path(input_path)
    if not path.exists():
        raise FileNotFoundError(f"Input fixture file not found: {path}")
    return run_replay(ReplayConfig(
        input_path=str(path), topic=topic or settings.kafka_topic_replay,
        bootstrap_servers=bootstrap_servers or settings.kafka_bootstrap_servers, rate=rate, dry_run=dry_run,
        manifest_dir=str(manifest_dir or settings.manifest_dir())))


def main(argv: list[str] | None = None) -> int:
    settings = Settings.from_env()
    p = argparse.ArgumentParser(description="Replay historical events to Kafka (confluent-kafka, D-16)")
    p.add_argument("--input", default=settings.fixture_path, help="fixture JSONL, replay export root or slice directory")
    p.add_argument("--bootstrap-servers", default=settings.kafka_bootstrap_servers)
    p.add_argument("--topic", default=settings.kafka_topic_replay)
    p.add_argument("--rate", type=float, default=0.0, help="events per second (token bucket)")
    p.add_argument("--max", dest="max_rate", action="store_true", help="unthrottled")
    p.add_argument("--speedup", type=float, default=0.0, help="event-time pacing compressed X times")
    p.add_argument("--limit", type=int, default=0)
    p.add_argument("--workers", type=int, default=1)
    p.add_argument("--inject-late", type=float, default=0.0, help="fraction of events re-sent late (new event_id)")
    p.add_argument("--late-by", default="15m", help="how far the event-time cursor must be past the event, e.g. 15m")
    p.add_argument("--duplicate-fraction", type=float, default=0.0)
    p.add_argument("--days", default=None, help="export days to replay, e.g. 1-3 (default all)")
    p.add_argument("--dry-run", action="store_true", help="build and count events without sending")
    p.add_argument("--manifest-dir", default=str(settings.manifest_dir()))
    p.add_argument("--progress-jsonl", default=None, help="stream progress JSONL (path or 'auto' = newest) to report watermark drops")
    p.add_argument("--drops-wait", type=float, default=15.0)
    args = p.parse_args(argv)
    days = tuple(int(x) for x in args.days.split("-")) if args.days else None
    if days and len(days) == 1:
        days = (days[0], days[0])
    progress = args.progress_jsonl
    if progress == "auto":
        from adaptive_recommender.streaming.progress import PROGRESS_DIR

        files = sorted(PROGRESS_DIR.glob("*.jsonl"), key=lambda f: f.stat().st_mtime)
        progress = str(files[-1]) if files else None
    cfg = ReplayConfig(input_path=args.input, topic=args.topic, bootstrap_servers=args.bootstrap_servers,
                       rate=args.rate, max_rate=args.max_rate, speedup=args.speedup, limit=args.limit,
                       workers=args.workers, inject_late=args.inject_late, late_by=args.late_by,
                       duplicate_fraction=args.duplicate_fraction, dry_run=args.dry_run, days=days,
                       manifest_dir=args.manifest_dir, progress_jsonl=progress, drops_wait_s=args.drops_wait)
    try:
        manifest = run_replay(cfg)
        print(json.dumps({k: v for k, v in manifest.items() if k != "send_histogram_per_second"}, indent=2))
        return 0 if manifest["events_failed"] == 0 else 1
    except Exception as exc:  # noqa: BLE001
        print(f"ERROR: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
