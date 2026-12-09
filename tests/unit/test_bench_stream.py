"""P7 B5/B7: window assignment, slope, saturation, late-event reconciliation, validation of window-based results."""

import unittest
from datetime import datetime, timedelta, timezone

from adaptive_recommender.bench import harness, stream_result as sr

T0 = datetime(2026, 12, 1, 12, 0, 0, tzinfo=timezone.utc)


def iso(sec: float) -> str:
    return (T0 + timedelta(seconds=sec)).isoformat().replace("+00:00", "Z")


def line(sec, batch, rows, dur_ms, state=10):
    return {"timestamp": iso(sec), "batchId": batch, "numInputRows": rows, "batchDurationMs": dur_ms, "stateRowsTotal": state, "stateMemoryBytes": 100,
            "stateRowsDroppedByWatermark": 0}


class StatsTests(unittest.TestCase):
    def test_slope_is_least_squares(self):
        self.assertEqual(sr.slope([(0, 0), (10, 100), (20, 200)]), 10.0)
        self.assertIsNone(sr.slope([(0, 5)]))
        self.assertIsNone(sr.slope([(3, 1), (3, 9)]))

    def test_window_bounds_skip_the_warmup(self):
        b = sr.window_bounds(T0, 30, 60, 3)
        self.assertEqual((b[0][0] - T0).total_seconds(), 30)
        self.assertEqual((b[2][1] - T0).total_seconds(), 210)

    def test_parse_ts_accepts_z_and_offset(self):
        self.assertEqual(sr.parse_ts("2026-12-01T12:00:00.500Z"), T0 + timedelta(milliseconds=500))
        self.assertEqual(sr.parse_ts("2026-12-01T12:00:00+00:00"), T0)


class WindowTests(unittest.TestCase):
    def build(self, consumed_per_batch, produced_per_s, lag_growth):
        progress = [line(s, i, consumed_per_batch, 1500) for i, s in enumerate(range(0, 240, 2))]
        hist = {str(s): produced_per_s for s in range(0, 240)}
        lag = [{"ts": iso(s), "total_lag": lag_growth * s} for s in range(0, 240, 5)]
        latency = [{"batch_id": i, "latency_ms": 1000.0 + i} for i in range(0, 120) for _ in range(2)]
        return sr.build_windows(t0=T0, warmup_s=30, window_s=60, n=3, progress=progress, latency=latency, lag=lag, histogram=hist)

    def test_keeping_up_is_not_saturated(self):
        w = self.build(consumed_per_batch=2000, produced_per_s=1000, lag_growth=0)
        self.assertEqual(len(w), 3)
        self.assertEqual(w[0]["produced_rows_per_s"], 1000.0)
        self.assertEqual(w[0]["input_rows_per_s"], 1000.0)  # 30 batches x 2000 / 60 s
        self.assertFalse(any(x["saturated"] for x in w))
        self.assertEqual(w[0]["lag_slope_rows_per_s"], 0.0)
        s = sr.summarize_windows(w)
        self.assertFalse(s["saturated"])
        self.assertIn("not independent repetitions", s["window_kind"])

    def test_falling_behind_with_growing_lag_is_saturated_in_every_window(self):
        w = self.build(consumed_per_batch=1000, produced_per_s=2000, lag_growth=500)
        self.assertTrue(all(x["saturated"] for x in w))
        self.assertEqual(sr.summarize_windows(w)["saturated_windows"], 3)
        self.assertAlmostEqual(w[1]["lag_slope_rows_per_s"], 500.0, places=1)

    def test_slow_consumption_without_lag_growth_is_not_saturation(self):
        w = self.build(consumed_per_batch=1000, produced_per_s=2000, lag_growth=0)
        self.assertFalse(any(x["saturated"] for x in w))

    def test_latency_percentiles_use_the_batches_of_the_window(self):
        w = self.build(2000, 1000, 0)
        self.assertEqual(w[0]["latency_rows"], 2 * 30)
        self.assertLess(w[0]["latency_p50_ms"], w[2]["latency_p50_ms"])
        self.assertGreaterEqual(w[0]["latency_p99_ms"], w[0]["latency_p95_ms"])


class LateEventTests(unittest.TestCase):
    def test_all_three_sources_agree(self):
        r = sr.reconcile_late(injected_ids=100, events_sent=5100, spark_dropped=100, cassandra_event_count_sum=5000)
        self.assertEqual((r["late_accepted"], r["late_unaccounted"]), (0, 0))

    def test_accepted_late_events_show_in_the_state_total(self):
        r = sr.reconcile_late(injected_ids=100, events_sent=5100, spark_dropped=0, cassandra_event_count_sum=5100)
        self.assertEqual((r["late_accepted"], r["late_unaccounted"]), (100, 0))

    def test_mismatch_is_reported_not_hidden(self):
        r = sr.reconcile_late(injected_ids=100, events_sent=5100, spark_dropped=30, cassandra_event_count_sum=5050)
        self.assertEqual((r["late_accepted"], r["late_unaccounted"]), (50, 20))

    def test_without_cassandra_sum_only_the_two_known_counts(self):
        r = sr.reconcile_late(injected_ids=10, events_sent=100, spark_dropped=4, cassandra_event_count_sum=None)
        self.assertNotIn("late_accepted", r)


class ValidationTests(unittest.TestCase):
    def doc(self, **over):
        from tests.unit.test_bench import good_doc

        d = good_doc(repetitions=[], windows=[{"i": 1}, {"i": 2}, {"i": 3}], summary={"window_kind": "consecutive windows"})
        d.update(over)
        return d

    def test_windows_alone_are_accepted_when_labelled(self):
        self.assertEqual(harness.validate_result(self.doc()), [])

    def test_windows_without_the_label_are_rejected(self):
        self.assertTrue(any("window_kind" in e for e in harness.validate_result(self.doc(summary={"x": 1}))))

    def test_two_windows_are_not_enough(self):
        self.assertTrue(any("< 3" in e for e in harness.validate_result(self.doc(windows=[{"i": 1}, {"i": 2}]))))


if __name__ == "__main__":
    unittest.main()
