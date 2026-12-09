"""P5-T8: stream transformation contract tests. A directory of JSON files is the streaming input (same
``classify`` / ``build_valid_stream`` / ``aggregate_windows`` functions as the Kafka job); no Kafka or Cassandra."""

from __future__ import annotations

import json
import shutil
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from tests.spark_support import HAS_SPARK

ROOT = Path(__file__).resolve().parents[2]
T0 = datetime(2026, 1, 1, 10, 0, 0, tzinfo=timezone.utc)


def event(eid, minutes=0.0, seconds_ahead=1.0, etype="view", user="u1", session="s1", code="electronics.phone",
          category_id=10, **extra) -> dict:
    t = T0 + timedelta(minutes=minutes)
    e = {"schema_version": 1, "event_id": eid, "event_time": t.isoformat(),
         "ingest_time": (t + timedelta(seconds=seconds_ahead)).isoformat(), "event_type": etype, "product_id": 1001,
         "category_id": category_id, "category_code": code, "brand": "b", "price": 10.0, "user_id": user,
         "user_session": session, "event_source": "browser"}
    e.update(extra)
    return e


@unittest.skipUnless(HAS_SPARK, "pyspark not installed (runs in spark-runner)")
class StreamContractTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        from adaptive_recommender.common.scoring import load_ranking_config
        from tests.spark_support import lake_spark

        cls.spark = lake_spark()
        cls.spark.conf.set("spark.sql.streaming.stateStore.providerClass",
                           "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider")
        cls.weights = load_ranking_config(ROOT / "config" / "ranking.json").session_weights

    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="stream-test-"))
        for d in ("in", "in_live", "in_replay"):
            (self.tmp / d).mkdir()
        self.files = 0

    def tearDown(self) -> None:
        shutil.rmtree(self.tmp, ignore_errors=True)

    def put(self, lines: list, inbox: str = "in") -> None:
        self.files += 1
        text = "\n".join(x if isinstance(x, str) else json.dumps(x) for x in lines)
        (self.tmp / inbox / f"batch{self.files:03d}.json").write_text(text + "\n", encoding="utf-8")

    def raw(self, *inboxes: str):
        from pyspark.sql import functions as F

        src = None
        for inbox in (inboxes or ("in",)):
            part = self.spark.readStream.format("text").load(str(self.tmp / inbox))
            src = part if src is None else src.unionByName(part)
        return src.select("value", F.lit("ecommerce.live").alias("topic"), F.lit(0).alias("partition"),
                          F.lit(0).cast("long").alias("offset"), F.current_timestamp().alias("timestamp"))

    def run_once(self, watermark="10 minutes", window="30 minutes", inboxes=("in",), ck="ck"):
        """One ``availableNow`` pass over the new files (same checkpoint across calls). Returns (windows, invalid, progress)."""
        from adaptive_recommender.streaming import stream_events as se

        windows, invalid = [], []
        classified = se.classify(se.parse_events(self.raw(*inboxes)), 5.0)
        intent = se.aggregate_windows(se.build_valid_stream(classified, watermark, self.weights), window)
        q1 = (intent.writeStream.outputMode("update").foreachBatch(lambda df, i: windows.extend(df.collect()))
              .option("checkpointLocation", str(self.tmp / f"{ck}_intent")).trigger(availableNow=True).start())
        q1.awaitTermination()
        bad = classified.where("quality_error IS NOT NULL").select("raw_value", "quality_error", "user_key", "category_key")
        q2 = (bad.writeStream.outputMode("append").foreachBatch(lambda df, i: invalid.extend(df.collect()))
              .option("checkpointLocation", str(self.tmp / f"{ck}_dlq")).trigger(availableNow=True).start())
        q2.awaitTermination()
        return windows, invalid, q1.recentProgress

    @staticmethod
    def by_key(rows):
        return {(r["user_key"], r["user_session"], r["category_key"], r["window_start"]): r for r in rows}

    # ------------------------------------------------------------------ cases from P5-T8
    def test_duplicate_event_id_is_counted_once(self) -> None:
        self.put([event("e1"), event("e1", seconds_ahead=2.0), event("e2", minutes=1)])
        windows, invalid, _ = self.run_once()
        self.assertEqual(invalid, [])
        (row,) = windows
        self.assertEqual(row["event_count"], 2)  # e1 once, e2 once
        self.assertEqual(row["raw_score"], 2.0)

    def test_late_event_beyond_the_watermark_is_dropped(self) -> None:
        self.put([event("a", minutes=0), event("b", minutes=60)])  # watermark becomes 11:00 - 10 min = 10:50
        windows, _, _ = self.run_once()
        self.assertEqual(len(windows), 2)
        self.put([event("late", minutes=5)])  # 10:05 < 10:50 -> dropped
        windows2, _, progress = self.run_once()
        dropped = sum(op.get("numRowsDroppedByWatermark", 0) for p in progress for op in p.get("stateOperators", []))
        self.assertGreaterEqual(dropped, 1)
        self.assertEqual([r for r in windows2 if r["last_event_time"] == T0 + timedelta(minutes=5)], [])

    def test_invalid_json_is_routed_with_unparseable_json(self) -> None:
        self.put(["this is not json", "{broken", json.dumps(event("ok"))])
        windows, invalid, _ = self.run_once()
        self.assertEqual(len(windows), 1)
        reasons = sorted((r["raw_value"], r["quality_error"]) for r in invalid)
        self.assertEqual(reasons, [("this is not json", "unparseable_json"), ("{broken", "unparseable_json")])

    def test_other_reason_codes_are_kept(self) -> None:
        self.put([event("t1", etype="teleport"), event("t2", price=-1.0), event("t3", product_id=0),
                  event("t4", schema_version=2), event("t5", seconds_ahead=-60.0), event("t6", user=None, session=None),
                  event("t7", code=None, category_id=None)])
        _, invalid, _ = self.run_once()
        got = {json.loads(r["raw_value"])["event_id"]: r["quality_error"] for r in invalid}
        self.assertEqual(got, {"t1": "invalid_event_type", "t2": "negative_price", "t3": "invalid_product_id",
                               "t4": "invalid_schema_version", "t5": "event_time_after_ingest_time",
                               "t6": "missing_user_key", "t7": "missing_category_key"})

    def test_clock_skew_tolerance_of_five_seconds(self) -> None:
        self.put([event("ahead3", seconds_ahead=-3.0), event("ahead10", seconds_ahead=-10.0, minutes=1)])
        windows, invalid, _ = self.run_once()
        self.assertEqual([r["quality_error"] for r in invalid], ["event_time_after_ingest_time"])
        self.assertEqual(windows[0]["event_count"], 1)

    def test_null_category_code_uses_the_cid_key(self) -> None:
        self.put([event("c1", code=None, category_id=777)])
        (row,) = self.run_once()[0]
        self.assertEqual(row["category_key"], "cid:777")

    def test_anonymous_user_uses_the_anon_key(self) -> None:
        self.put([event("a1", user=None, session="sess-9")])
        (row,) = self.run_once()[0]
        self.assertEqual((row["user_key"], row["user_session"]), ("anon:sess-9", "sess-9"))

    def test_weights_come_from_ranking_config(self) -> None:
        self.put([event("w1", etype="view"), event("w2", etype="cart", minutes=1),
                  event("w3", etype="remove_from_cart", minutes=2), event("w4", etype="purchase", minutes=3)])
        (row,) = self.run_once()[0]
        self.assertEqual(row["raw_score"], 1.0 + 4.0 - 3.0 + 5.0)

    # ------------------------------------------------------------------ D-28: one watermark per input topic
    def test_replay_rows_survive_a_live_event_with_separate_queries(self) -> None:
        old = [event(f"r{i}", minutes=i) for i in range(3)]  # "2019" replay events, far behind the live event time
        for e in old:
            e["event_time"] = e["event_time"].replace("2026-01-01", "2019-10-01")
            e["ingest_time"] = e["ingest_time"].replace("2026-01-01", "2019-10-01")
        live = [event("live1", minutes=0)]  # 2026 live event

        # Control: ONE query over both topics. The live event is processed first and moves the single watermark to 2026;
        # the replay events of the next run are then late and dropped.
        self.put(live, "in_live")
        self.run_once(inboxes=("in_live", "in_replay"), ck="shared")
        self.put(old, "in_replay")
        shared_windows, _, progress = self.run_once(inboxes=("in_live", "in_replay"), ck="shared")
        self.assertEqual(shared_windows, [])
        self.assertGreaterEqual(sum(op.get("numRowsDroppedByWatermark", 0) for p in progress
                                    for op in p.get("stateOperators", [])), 3)

        # D-28: one query per topic, each with its own watermark and checkpoint: the replay rows are produced.
        self.run_once(inboxes=("in_live",), ck="live")  # the live event is processed in its own query
        replay_windows, _, _ = self.run_once(inboxes=("in_replay",), ck="replay")
        self.assertEqual(sum(r["event_count"] for r in replay_windows), 3)
        self.assertTrue(all(r["window_start"].year == 2019 for r in replay_windows))

    # ------------------------------------------------------------------ contract: sink windows == scoring.aggregate_events_to_windows
    def test_sink_windows_equal_the_python_aggregation_on_the_fixture(self) -> None:
        from adaptive_recommender.common import scoring
        from adaptive_recommender.common.keys import category_key_of, session_key_of, user_key_of
        from adaptive_recommender.common.validation import validate_event

        lines = [ln for ln in (ROOT / "data" / "sample" / "events.jsonl").read_text(encoding="utf-8").splitlines() if ln.strip()]
        extra = [event(f"x{i}", minutes=5 * i, etype=("view", "cart", "remove_from_cart", "purchase")[i % 4],
                       user=("u1", "u2", None)[i % 3], session=("s1", "s2")[i % 2],
                       code=(None, "audio.headphones")[i % 2], category_id=40 + i % 3) for i in range(14)]
        extra.append(event("x-late-window", minutes=95, user="u1", session="s1"))  # a second 30-minute window
        self.put(lines + [json.dumps(e) for e in extra])
        windows, invalid, _ = self.run_once(watermark="10 hours")

        accepted, seen = [], set()
        for ln in lines + [json.dumps(e) for e in extra]:
            payload = json.loads(ln)
            ev, errors = validate_event(payload, max_future_skew_s=5.0)
            if errors or payload["event_id"] in seen:
                continue
            seen.add(payload["event_id"])
            accepted.append({"user_key": user_key_of(payload.get("user_id"), payload.get("user_session")),
                             "user_session": session_key_of(payload.get("user_session")),
                             "category_key": category_key_of(payload.get("category_code"), payload.get("category_id")),
                             "event_type": payload["event_type"], "event_time": ev.event_time})
        expected = scoring.aggregate_events_to_windows(accepted, 30, self.weights)
        self.assertGreaterEqual(len(expected), 4)
        self.assertGreater(len(invalid), 0)  # the fixture's invalid rows are not aggregated

        def norm(ts):
            return ts.replace(tzinfo=timezone.utc) if ts.tzinfo is None else ts.astimezone(timezone.utc)

        got = {(r["user_key"], r["user_session"], r["category_key"], norm(r["window_start"])):
               (r["raw_score"], r["event_count"], norm(r["last_event_time"])) for r in windows}
        want = {(e["user_key"], e["user_session"], e["category_key"], norm(e["window_start"])):
                (e["raw_score"], e["event_count"], norm(e["last_event_time"])) for e in expected}
        self.assertEqual(got, want)


class StreamPureTests(unittest.TestCase):
    def test_progress_summary(self) -> None:
        from adaptive_recommender.streaming.progress import summarize_progress

        progress = {"name": "session_intent", "batchId": 7, "numInputRows": 120, "inputRowsPerSecond": 60.0,
                    "processedRowsPerSecond": 400.0, "durationMs": {"triggerExecution": 300},
                    "eventTime": {"watermark": "2026-01-01T10:50:00.000Z"},
                    "stateOperators": [{"numRowsTotal": 10, "numRowsUpdated": 4, "numRowsDroppedByWatermark": 1,
                                        "memoryUsedBytes": 1000},
                                       {"numRowsTotal": 5, "numRowsUpdated": 1, "numRowsDroppedByWatermark": 0,
                                        "memoryUsedBytes": 500}],
                    "sources": [{"endOffset": json.dumps({"ecommerce.live": {"0": 42, "1": 7}})}]}
        out = summarize_progress(progress, "run1")
        self.assertEqual((out["stateRowsTotal"], out["stateRowsUpdated"], out["stateRowsDroppedByWatermark"],
                          out["stateMemoryBytes"]), (15, 5, 1, 1500))
        self.assertEqual(out["batchDurationMs"], 300)
        self.assertEqual(out["endOffsets"], {"ecommerce.live": {"0": 42, "1": 7}})
        self.assertEqual(summarize_progress({}, "r")["stateRowsTotal"], 0)

    def test_starting_offsets_are_narrowed_to_the_subscribed_topic(self) -> None:
        from adaptive_recommender.streaming.stream_events import offsets_for

        both = json.dumps({"ecommerce.replay": {"0": 5, "1": 6}, "ecommerce.live": {"0": 1}})
        self.assertEqual(json.loads(offsets_for(both, "ecommerce.live")), {"ecommerce.live": {"0": 1}})
        self.assertEqual(json.loads(offsets_for(both, "ecommerce.replay,ecommerce.live")), json.loads(both))
        self.assertEqual(offsets_for("latest", "ecommerce.live"), "latest")
        self.assertEqual(offsets_for("earliest", "x"), "earliest")

    def test_checkpoint_paths_keep_uris_and_support_a_fresh_run(self) -> None:
        from adaptive_recommender.streaming.stream_events import checkpoint_path

        self.assertEqual(checkpoint_path("hdfs://namenode:8020/checkpoints/", "dlq", None),
                         "hdfs://namenode:8020/checkpoints/dlq")
        self.assertEqual(checkpoint_path("hdfs://namenode:8020/checkpoints", "session_intent", "e2e-1"),
                         "hdfs://namenode:8020/checkpoints/e2e-1/session_intent")


@unittest.skipUnless(HAS_SPARK, "pyspark not installed (runs in spark-runner)")
class KeyParityTests(unittest.TestCase):
    """The Spark column expressions and ``common/keys.py`` implement the same rule."""

    def test_spark_and_python_keys_agree(self) -> None:
        from pyspark.sql import functions as F

        from adaptive_recommender.common import keys
        from adaptive_recommender.streaming import stream_events as se
        from tests.spark_support import lake_spark

        cases = [("42", "s", "a.b", 1), (None, "s", None, 7), ("", "s", "", 7), (None, None, "a", None),
                 ("", "", None, None), ("7", None, None, 3)]
        df = lake_spark().createDataFrame(cases, "user_id string, user_session string, category_code string, category_id long")
        rows = df.select("user_id", "user_session", "category_code", "category_id", se.user_key_col().alias("uk"),
                         se.category_key_col().alias("ck"), se.session_key_col().alias("sk")).collect()
        for r in rows:
            self.assertEqual(r["uk"], keys.user_key_of(r["user_id"], r["user_session"]))
            self.assertEqual(r["ck"], keys.category_key_of(r["category_code"], r["category_id"]))
            self.assertEqual(r["sk"], keys.session_key_of(r["user_session"]))
        self.assertTrue(F is not None)


if __name__ == "__main__":
    unittest.main()
