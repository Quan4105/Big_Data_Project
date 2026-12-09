"""P5-T4 replay producer v2: pacing, worker partitioning, late/duplicate injection, sources, drop report (no Kafka)."""

from __future__ import annotations

import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from adaptive_recommender.common.keys import kafka_key_of
from adaptive_recommender.streaming import replay_producer as rp

T0 = datetime(2019, 11, 1, 0, 0, 0, tzinfo=timezone.utc)


def write_jsonl(path: Path, n: int, users: int = 6) -> None:
    rows = []
    for i in range(n):
        rows.append({"schema_version": 1, "event_id": f"e{i:04d}", "event_type": "view", "product_id": 1000 + i % 7,
                     "category_id": 10, "category_code": "a.b", "user_id": f"u{i % users}" if i % 5 else None,
                     "user_session": f"s{i % users}", "price": 1.0,
                     "event_time": (T0 + timedelta(minutes=i)).isoformat()})
    path.write_text("\n".join(json.dumps(r) for r in rows) + "\n", encoding="utf-8")


class FakeSender:
    def __init__(self) -> None:
        self.sent: list[tuple[str, str | None, dict]] = []

    def send(self, topic, key, value, on_delivery=None):
        self.sent.append((topic, key, json.loads(value)))
        if on_delivery:
            msg = type("M", (), {"partition": lambda s: len(self.sent) % 3, "offset": lambda s: len(self.sent)})()
            on_delivery(None, msg)

    def poll(self, timeout=0.0):
        pass

    def flush(self, timeout=0.0):
        return 0


class PacingTests(unittest.TestCase):
    def test_token_bucket_refills_in_bursts_and_never_exceeds_the_rate(self) -> None:
        now = [0.0]
        bucket = rp.TokenBucket(1000, clock=lambda: now[0])
        self.assertEqual(bucket.available(), 0)
        now[0] += 0.005  # below the 10 ms refill step: nothing yet
        self.assertEqual(bucket.available(), 0)
        now[0] += 0.005
        self.assertEqual(bucket.available(), 10)  # 10 ms * 1000/s
        bucket.consume(10)
        now[0] += 1.0  # a long pause is capped at a 50 ms burst, not 1000 events
        self.assertEqual(bucket.available(), 50)

    def test_parse_duration(self) -> None:
        self.assertEqual(rp.parse_duration("15m"), timedelta(minutes=15))
        self.assertEqual(rp.parse_duration("90s"), timedelta(seconds=90))
        self.assertEqual(rp.parse_duration("2h"), timedelta(hours=2))
        self.assertEqual(rp.parse_duration("15 minutes"), timedelta(minutes=15))


class WorkerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / "events.jsonl"
        write_jsonl(self.path, 60)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def cfg(self, **kw) -> rp.ReplayConfig:
        return rp.ReplayConfig(input_path=str(self.path), topic="t", manifest_dir=self.tmp.name, **kw)

    def test_canonical_event_key_and_ingest_time(self) -> None:
        sender = FakeSender()
        before = datetime.now(timezone.utc)
        stats = rp.run_worker(self.cfg(), 0, sender)
        self.assertEqual((stats.sent, stats.delivered, stats.failed), (60, 60, 0))
        topic, key, event = sender.sent[0]
        self.assertEqual((topic, event["schema_version"], event["event_source"]), ("t", 1, "historical_replay"))
        self.assertEqual(key, kafka_key_of(event))
        self.assertGreaterEqual(datetime.fromisoformat(event["ingest_time"]), before)
        anonymous = next(e for _, k, e in sender.sent if e.get("user_id") is None)
        self.assertTrue(kafka_key_of(anonymous).startswith("anon:"))  # anonymous user -> anon:<session> key
        self.assertEqual(event["event_time"], T0.isoformat())  # event_time preserved

    def test_workers_partition_users_stably_and_cover_everything_once(self) -> None:
        seen: dict[str, int] = {}
        total = 0
        for i in range(3):
            sender = FakeSender()
            rp.run_worker(self.cfg(workers=3), i, sender)
            for _, key, event in sender.sent:
                self.assertEqual(rp.worker_of(key, 3), i)
                self.assertEqual(seen.setdefault(key or "", i), i)  # one user -> one worker
                total += 1
        self.assertEqual(total, 60)  # nothing lost, nothing sent twice

    def test_limit_is_the_total_across_workers(self) -> None:
        counts = [rp.run_worker(self.cfg(workers=2, limit=20), i, FakeSender()).sent for i in range(2)]
        self.assertLessEqual(sum(counts), 20)
        self.assertGreater(sum(counts), 0)

    def test_late_injection_waits_for_the_event_time_cursor(self) -> None:
        sender = FakeSender()
        stats = rp.run_worker(self.cfg(inject_late=0.3, late_by="10m"), 0, sender)
        late = [(i, e) for i, (_, _, e) in enumerate(sender.sent) if e["event_source"] == "late_injection"]
        self.assertGreater(stats.late_injected, 0)
        self.assertEqual(len(late), stats.late_injected)
        self.assertEqual(sorted(stats.late_ids), sorted(e["event_id"] for _, e in late))
        originals = {e["event_id"]: (i, e) for i, (_, _, e) in enumerate(sender.sent) if e["event_source"] != "late_injection"}
        tail = len(sender.sent)  # copies released because the input ran out form a contiguous tail
        while tail > 0 and sender.sent[tail - 1][2]["event_source"] == "late_injection":
            tail -= 1
        released_by_cursor = 0
        for position, copy in late:
            self.assertTrue(copy["event_id"].endswith(":late"))
            _, original = originals[copy["event_id"][:-5]]
            self.assertEqual(copy["event_time"], original["event_time"])  # lateness comes from the event-time cursor
            if position < tail:  # released while the replay was running: the cursor is >= late_by past the event
                cursor = max(parse(e["event_time"]) for _, _, e in sender.sent[:position]
                             if e["event_source"] != "late_injection")
                self.assertGreaterEqual(cursor, parse(original["event_time"]) + timedelta(minutes=10))
                released_by_cursor += 1
        self.assertGreater(released_by_cursor, 0)
        self.assertEqual(rp.selected("e0001", 0.3, "late"), rp.selected("e0001", 0.3, "late"))  # deterministic

    def test_duplicate_fraction_resends_the_same_event_id(self) -> None:
        sender = FakeSender()
        stats = rp.run_worker(self.cfg(duplicate_fraction=0.5), 0, sender)
        ids = [e["event_id"] for _, _, e in sender.sent]
        self.assertGreater(stats.duplicates_injected, 0)
        self.assertEqual(len(ids) - len(set(ids)), stats.duplicates_injected)
        self.assertEqual(stats.sent, 60 + stats.duplicates_injected)

    def test_manifest_histogram_and_offsets(self) -> None:
        manifest = rp.run_replay(self.cfg(dry_run=True, run_id="t1"))
        self.assertEqual((manifest["status"], manifest["events_sent"], manifest["events_failed"]), ("SUCCESS", 60, 0))
        self.assertEqual(sum(manifest["send_histogram_per_second"].values()), 60)
        self.assertEqual(manifest["mode"], "unthrottled")
        self.assertTrue((Path(self.tmp.name) / "replay-t1.json").is_file())
        stats = rp.run_worker(self.cfg(), 0, FakeSender())
        self.assertEqual(sorted(stats.offsets), [0, 1, 2])
        self.assertEqual(stats.first_event_id, "e0000")


def parse(ts: str) -> datetime:
    return datetime.fromisoformat(ts)


class SourceTests(unittest.TestCase):
    def test_export_root_slice_and_days(self) -> None:
        import pyarrow as pa
        import pyarrow.parquet as pq

        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for day in (1, 2):
                rows = [{"event_id": f"d{day}-{i}", "event_time": datetime(2019, 11, day, 0, i), "event_type": "view",
                         "product_id": 5, "category_id": 3, "category_code": None, "brand": None, "price": float("nan"),
                         "user_id": "u1", "user_session": "s"} for i in range(3)]
                (root / f"day={day:02d}").mkdir()
                pq.write_table(pa.Table.from_pylist(rows), root / f"day={day:02d}" / "events.parquet")
            all_rows = [r for _, r in rp.iter_source(root)]
            self.assertEqual(len(all_rows), 6)
            self.assertEqual(all_rows[0]["event_time"], "2019-11-01T00:00:00+00:00")
            self.assertIsNone(all_rows[0].get("price"))  # NaN is dropped, not sent as NaN
            self.assertEqual(len([r for _, r in rp.iter_source(root, (2, 2))]), 3)
            self.assertEqual(len([r for _, r in rp.iter_source(root / "day=01")]), 3)  # slice directory
            with self.assertRaises(FileNotFoundError):
                list(rp.iter_source(root / "nothing"))
            sender = FakeSender()
            cfg = rp.ReplayConfig(input_path=str(root), topic="t", manifest_dir=tmp)
            rp.run_worker(cfg, 0, sender)
            event = sender.sent[0][2]
            self.assertEqual((event["schema_version"], event["event_source"]), (1, "historical_replay"))
            self.assertEqual(event["event_id"], "d1-0")  # Silver event_id is kept


class DropReportTests(unittest.TestCase):
    def test_watermark_drops_since_start_of_run(self) -> None:
        from adaptive_recommender.streaming.progress import watermark_drops_since

        start = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)

        def line(name, minutes, dropped):
            return json.dumps({"name": name, "logged_at": (start + timedelta(minutes=minutes)).isoformat(),
                               "stateRowsDroppedByWatermark": dropped, "watermark": f"w{minutes}"})

        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "p.jsonl"
            path.write_text("\n".join([line("session_intent_replay", -5, 99), line("session_intent_replay", 1, 4),
                                       line("session_intent_live", 2, 50), line("session_intent_replay", 3, 6)]) + "\n")
            out = watermark_drops_since(path, start)
            self.assertEqual((out["batches"], out["rows_dropped_by_watermark"], out["last_watermark"]), (2, 10, "w3"))
            self.assertEqual(watermark_drops_since(Path(tmp) / "none.jsonl", start)["rows_dropped_by_watermark"], 0)


if __name__ == "__main__":
    unittest.main()
