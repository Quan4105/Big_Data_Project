import unittest

from adaptive_recommender.common.e2e_report import (
    STATUS_FAILED,
    STATUS_PASSED,
    STATUS_UNCONFIRMED,
    evaluate_checks,
    render_report,
    status_label,
)

VERDICT_FAILED = "VERDICT: GATE G2 VERTICAL SLICE FAILED"
VERDICT_PASSED = "VERDICT: GATE G2 VERTICAL SLICE PASSED"


def passing_result() -> dict:
    return {
        "started_at": "2026-11-30T00:00:00+00:00",
        "duration_s": "1.00",
        "user_id": "user-2",
        "session_id": "session-e2e-test",
        "kafka_bootstrap": "localhost:9092",
        "cassandra": "localhost:9042",
        "api_health_ok": True,
        "api_storage": "cassandra",
        "expected_product_id": 1002,
        "provenance": {"git_head": "abc123", "worktree_dirty": True, "worktree_diff_sha256": "f" * 64},
        "baseline_recs": [
            {"product_id": 1003, "brand": "demo", "category_code": "electronics.audio", "score": 0.57,
             "reason": "long_term_preference", "score_components": {"als": 1.0, "session_intent": 0.0}},
            {"product_id": 1002, "brand": "demo", "category_code": "electronics.smartphone", "score": 0.35,
             "reason": "long_term_preference", "score_components": {"als": 0.51, "session_intent": 0.0}},
        ],
        "events": [
            {"event_type": "view", "product_id": 1002, "category_code": "electronics.smartphone",
             "brand": "demo", "topic": "ecommerce.live", "event_id": "e2e-view"},
        ],
        "kafka_offsets": {"start": {"ecommerce.live": {"0": 5}}, "end": {"ecommerce.live": {"0": 8}}},
        "stream_manifest": {"run_id": "r1", "intents_written": 1, "dlq_messages_added": 1,
                            "watermark": "10 minutes", "checkpoint_dir": "data/checkpoints/e2e_test/x"},
        "adapted_recs": [
            {"product_id": 1002, "brand": "demo", "category_code": "electronics.smartphone", "score": 0.70,
             "reason": "session_intent", "score_components": {"als": 0.51, "session_intent": 1.0}},
            {"product_id": 1003, "brand": "demo", "category_code": "electronics.audio", "score": 0.57,
             "reason": "long_term_preference", "score_components": {"als": 1.0, "session_intent": 0.0}},
        ],
        "dlq_verified": True,
        "fallback_verified": True,
    }


class StatusLabelTests(unittest.TestCase):
    def test_mapping(self) -> None:
        self.assertEqual(status_label(True), STATUS_PASSED)
        self.assertEqual(status_label(False), STATUS_FAILED)
        self.assertEqual(status_label(None), STATUS_UNCONFIRMED)
        self.assertEqual(status_label(False, unconfirmed_on_false=True), STATUS_UNCONFIRMED)
        self.assertEqual(status_label(True, unconfirmed_on_false=True), STATUS_PASSED)


class RenderReportTests(unittest.TestCase):
    def setUp(self):
        # the fixture score numbers are written for the hypothesis weights (w_session_intent 0.35); D-30 changed config/ranking.json
        from unittest import mock

        p = mock.patch("adaptive_recommender.common.e2e_report.RANKING_CONFIG", "config/ranking.hypothesis.json")
        p.start()
        self.addCleanup(p.stop)

    def test_all_checks_pass(self) -> None:
        text, passed = render_report(passing_result())
        self.assertTrue(passed)
        self.assertIn(VERDICT_PASSED, text)
        self.assertNotIn("[" + STATUS_FAILED + "]", text)
        self.assertNotIn("[" + STATUS_UNCONFIRMED + "]", text)
        self.assertIn("git_head: abc123", text)
        self.assertIn("ecommerce.live [p0=5]", text)

    def test_dlq_not_observed_is_unconfirmed_and_fails_gate(self) -> None:
        result = passing_result()
        result["dlq_verified"] = False
        text, passed = render_report(result)
        self.assertFalse(passed)
        self.assertIn("[UNCONFIRMED]", text)
        self.assertIn(VERDICT_FAILED, text)
        self.assertNotIn(VERDICT_PASSED, text)

    def test_wrong_top_product_fails(self) -> None:
        result = passing_result()
        result["adapted_recs"] = list(reversed(result["adapted_recs"]))
        text, passed = render_report(result)
        self.assertFalse(passed)
        self.assertIn("[FAILED] Adapted Rank 1 is the session product #1002", text)
        self.assertIn(VERDICT_FAILED, text)

    def test_unchanged_rank_fails(self) -> None:
        result = passing_result()
        result["baseline_recs"] = result["adapted_recs"]
        _, passed = render_report(result)
        self.assertFalse(passed)

    def test_missing_adapted_recs_are_unconfirmed(self) -> None:
        result = passing_result()
        result["adapted_recs"] = []
        text, passed = render_report(result)
        self.assertFalse(passed)
        self.assertIn("(no adapted recommendations returned)", text)
        labels = [label for _, label, _ in evaluate_checks(result)]
        self.assertIn(STATUS_UNCONFIRMED, labels)

    def test_fallback_and_health_failures(self) -> None:
        for key in ("fallback_verified", "api_health_ok"):
            result = passing_result()
            result[key] = False
            text, passed = render_report(result)
            self.assertFalse(passed, key)
            self.assertIn(VERDICT_FAILED, text)

    def test_score_must_rise_by_the_intent_weight_times_the_share(self) -> None:
        result = passing_result()
        result["adapted_recs"][0]["score"] = 0.45  # +0.10 only, the contract requires +0.35 x 1.0
        text, passed = render_report(result)
        self.assertFalse(passed)
        self.assertIn("[FAILED] Session product's score rose by w_session_intent x share", text)
        self.assertIn("[PASSED] Session product's score rose by w_session_intent x share", render_report(passing_result())[0])

    def test_zero_intent_fails(self) -> None:
        result = passing_result()
        result["adapted_recs"][0]["score_components"]["session_intent"] = 0.0
        _, passed = render_report(result)
        self.assertFalse(passed)


if __name__ == "__main__":
    unittest.main()
