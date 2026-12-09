"""P8: ground truth and comparison for the recovery tests."""

import unittest
from datetime import datetime, timezone

from adaptive_recommender.recovery import ground_truth as gt

W = {"view": 1.0, "cart": 4.0, "remove_from_cart": -3.0, "purchase": 5.0}


def ev(i, typ="view", t="2019-11-01T10:05:00+00:00", user="u1", session="s1", cat="a.b", product=5, **kw):
    d = {"event_id": f"e{i}", "event_time": t, "event_type": typ, "product_id": product, "category_code": cat, "category_id": 9,
         "user_id": user, "user_session": session}
    d.update(kw)
    return d


class SegmentTests(unittest.TestCase):
    def test_parse(self):
        self.assertEqual(gt.parse_segments("50000,20000@10-10"), [gt.Segment(50000), gt.Segment(20000, (10, 10))])
        self.assertEqual(gt.parse_segments("5@2-4")[0].days, (2, 4))


class ExpectedTests(unittest.TestCase):
    def test_aggregates_per_30_min_window(self):
        table, stats = gt.expected_windows([ev(1), ev(2, "cart"), ev(3, t="2019-11-01T10:35:00+00:00")], W)
        self.assertEqual(len(table), 2)
        first = table[("u1", "s1", "a.b", datetime(2019, 11, 1, 10, 0, tzinfo=timezone.utc))]
        self.assertEqual((first["raw_score"], first["event_count"]), (5.0, 2))
        self.assertEqual(stats["accepted"], 3)

    def test_invalid_and_duplicate_events_are_not_counted(self):
        events = [ev(1), ev(1), ev(2, typ="click"), ev(3, product=0), ev(4, price=-1), ev(5, cat=None, category_id=None), ev(6, user=None, session="")]
        table, stats = gt.expected_windows(events, W)
        self.assertEqual((stats["accepted"], stats["duplicate_event_ids"], stats["invalid"]), (1, 1, 5))
        self.assertEqual(stats["invalid_by_reason"]["invalid_event_type"], 1)
        self.assertEqual(sum(r["event_count"] for r in table.values()), 1)

    def test_anonymous_user_key(self):
        table, _ = gt.expected_windows([ev(1, user=None, session="sx")], W)
        self.assertEqual(next(iter(table))[0], "anon:sx")


class CompareTests(unittest.TestCase):
    def setUp(self):
        self.t = datetime(2019, 11, 1, 10, 0, tzinfo=timezone.utc)
        self.exp = {("u", "s", "c", self.t): {"raw_score": 5.0, "event_count": 2}}

    def test_equal(self):
        r = gt.compare(self.exp, {("u", "s", "c", self.t): {"raw_score": 5.0, "event_count": 2}})
        self.assertTrue(r["equal"])

    def test_missing_extra_and_mismatch_are_counted_separately(self):
        t2 = datetime(2019, 11, 1, 11, 0, tzinfo=timezone.utc)
        act = {("u", "s", "c", self.t): {"raw_score": 6.0, "event_count": 3}, ("u", "s", "c", t2): {"raw_score": 1.0, "event_count": 1}}
        r = gt.compare(self.exp, act)
        self.assertEqual((r["missing_keys"], r["extra_keys"], r["raw_score_mismatches"], r["event_count_mismatches"]), (0, 1, 1, 1))
        self.assertFalse(r["equal"])
        r2 = gt.compare(self.exp, {})
        self.assertEqual(r2["missing_keys"], 1)

    def test_float_tolerance(self):
        r = gt.compare(self.exp, {("u", "s", "c", self.t): {"raw_score": 5.0 + 1e-9, "event_count": 2}})
        self.assertTrue(r["equal"])


class AbortTests(unittest.TestCase):
    """P8-C1: a low-memory abort ends every wait, skips the comparison and is recorded as ABORTED (exit 3), never as a mismatch."""

    def setUp(self):
        import sys
        import tempfile
        from pathlib import Path
        from unittest import mock

        sys.path.insert(0, "scripts")
        import recovery

        self.rec = recovery
        self.tmp = tempfile.TemporaryDirectory()
        self.patches = [mock.patch.object(recovery, "OUT", Path(self.tmp.name)), mock.patch.object(recovery, "docker", mock.Mock()),
                        mock.patch.object(recovery.T, "t_stream_stop", mock.Mock(return_value=0)),
                        mock.patch.object(recovery.T, "host_free_memory_mb", mock.Mock(return_value=5000)),
                        mock.patch.object(recovery.T, "run", mock.Mock(side_effect=AssertionError("comparison must not run after an abort")))]
        for p in self.patches:
            p.start()

    def tearDown(self):
        for p in self.patches:
            p.stop()
        self.tmp.cleanup()

    def test_after_an_abort_every_wait_and_mark_raises(self):
        t = self.rec.Test("rx-test", "d")
        t.abort.set()
        with self.assertRaises(self.rec.Aborted):
            t.mark("anything")
        with self.assertRaises(self.rec.Aborted):
            self.rec.wait_drained("rid", self.rec.now(), 1, t)
        with self.assertRaises(self.rec.Aborted):
            self.rec.compare("1000", "x")  # T.run is mocked to fail: the comparison must not even start
        t.stop.set()

    def test_abort_finish_writes_aborted_evidence_and_exit_3(self):
        import json
        from pathlib import Path

        t = self.rec.Test("rx-test", "d")
        t.abort.set()
        self.assertEqual(t.abort_finish(), 3)
        doc = json.loads(next(Path(self.tmp.name).glob("rx-test-*.json")).read_text(encoding="utf-8"))
        self.assertTrue(doc["verdict"].startswith("ABORTED"))
        self.assertTrue(doc["aborted_low_memory"])
        self.assertEqual(doc["results"], {})


if __name__ == "__main__":
    unittest.main()
