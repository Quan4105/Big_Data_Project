"""P6-T2/T3: evaluation scorers and metrics (pure Python, no Spark)."""

from __future__ import annotations

import math
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd

from adaptive_recommender.common import scoring
from adaptive_recommender.evaluation import metrics, scorers

CFG = scoring.load_ranking_config(Path(__file__).resolve().parents[2] / "config" / "ranking.hypothesis.json")
T = datetime(2019, 11, 3, 12, 0, 0, tzinfo=timezone.utc)
M = scorers.ProductMeta


def catalog() -> scorers.Catalog:
    products = {
        1: M("phones", "apple", 0.9), 2: M("phones", "samsung", 0.5), 3: M("audio", "sony", 0.3),
        4: M("audio", "bose", 0.8), 5: M("tv", "lg", 1.0), 6: M("phones", "xiaomi", 0.2), 7: M("audio", "jbl", 0.1),
    }
    return scorers.Catalog(products, {"phones": [1, 2, 6], "audio": [4, 3, 7], "tv": [5]}, [5, 1, 4, 2, 3, 6, 7])


def ev(minutes_before: float, category: str, etype: str = "view") -> dict:
    return {"event_time": T - timedelta(minutes=minutes_before), "event_type": etype, "category_key": category, "product_id": 0}


class MetricTests(unittest.TestCase):
    def test_metric_values_by_hand(self) -> None:
        ranks = np.array([1, 3, 0, 12])
        m5 = scorers_metrics = metrics.metric_matrix(ranks, 5)
        self.assertEqual(list(m5["HitRate"]), [1.0, 1.0, 0.0, 0.0])
        self.assertAlmostEqual(m5["NDCG"][1], 1 / math.log2(4))  # rank 3 -> 0.5
        self.assertAlmostEqual(m5["MRR"][1], 1 / 3)
        self.assertEqual(m5["NDCG"][2], 0.0)  # not in the pool is always a miss
        m20 = metrics.metric_matrix(ranks, 20)
        self.assertEqual(m20["HitRate"][3], 1.0)  # rank 12 is inside K=20
        self.assertAlmostEqual(m20["NDCG"][3], 1 / math.log2(13))
        self.assertEqual(scorers_metrics["HitRate"].sum(), 2.0)

    def frame(self) -> pd.DataFrame:
        rows = []
        for i in range(40):
            rank = [1, 2, 0, 7, 25][i % 5]
            rows.append({"system": "als", "user_session": f"s{i // 4}", "target_rank": rank,
                         "category_shift": i % 2 == 0, "same_category": i % 2 == 1,
                         "target_event_type": "purchase" if i % 10 == 0 else "view"})
        return pd.DataFrame(rows)

    def test_evaluate_values_ci_and_determinism(self) -> None:
        df = self.frame()
        a = metrics.evaluate(df, ks=(10,), n_boot=50)
        b = metrics.evaluate(df, ks=(10,), n_boot=50)
        self.assertEqual(a, b)  # fixed seed per (system, segment)
        hit = next(r for r in a if r["segment"] == "all" and r["metric"] == "HitRate")
        self.assertAlmostEqual(hit["value"], 3 / 5)  # ranks 1, 2, 7 of five are inside K=10
        self.assertLessEqual(hit["ci_low"], hit["value"])
        self.assertGreaterEqual(hit["ci_high"], hit["value"])
        self.assertEqual((hit["n_points"], hit["n_sessions"]), (40, 10))
        segs = {r["segment"]: r["n_points"] for r in a if r["metric"] == "HitRate"}
        self.assertEqual(segs["category_shift"] + segs["same_category"], 40)
        self.assertEqual(segs["purchase_points"], 4)

    def test_pool_ceiling_and_coverage_and_cold(self) -> None:
        ceil = {(r["system"], r["segment"]): r["in_pool_share"] for r in metrics.pool_ceiling(self.frame())}
        self.assertAlmostEqual(ceil[("als", "all")], 4 / 5)  # rank 0 is the only target outside the pool
        cov = metrics.coverage({"als": [[1, 2], [2, 3]], "pop": [[1]]}, 10)
        self.assertEqual(cov["als"]["distinct_items"], 3)
        self.assertAlmostEqual(cov["als"]["coverage"], 0.3)
        cold = metrics.cold_user_stats(100, 25, 500, 100)
        self.assertEqual(cold["share_cold_sessions"], 0.25)
        self.assertIn("no metrics", cold["note"])


class ScorerTests(unittest.TestCase):
    def feats(self, prefix, cands=((3, 0.9), (1, 0.8), (2, 0.1)), brand=None) -> scorers.PointFeatures:
        return scorers.point_features(T, prefix, [c[0] for c in cands], [c[1] for c in cands], brand or {},
                                      CFG.session_weights)

    def test_als_system_keeps_the_candidate_order_and_ignores_the_session(self) -> None:
        f = self.feats([ev(1, "phones", "cart")])
        order = [i.product_id for i in scorers.rank_point("als", f, CFG, catalog()).items]
        self.assertEqual(order, [3, 1, 2])  # ALS order, the session does not move anything
        self.assertEqual(scorers.rank_point("als", f, CFG, catalog()).route, "known_user")

    def test_popularity_systems_use_no_user_data(self) -> None:
        f = self.feats([], brand={"sony": 1.0})
        pop = scorers.rank_point("popularity", f, CFG, catalog())
        self.assertEqual(pop.route, "global_popular")
        self.assertEqual([i.product_id for i in pop.items][:3], [5, 1, 4])  # popularity 1.0, 0.9, 0.8; brand ignored
        self.assertEqual(scorers.rank_point("popularity_session", f, CFG, catalog()).route, "global_popular")  # no prefix rows
        ps = scorers.rank_point("popularity_session", self.feats([ev(1, "audio", "cart")]), CFG, catalog())
        self.assertEqual(ps.route, "session_only")
        self.assertEqual(ps.items[0].category_key, "audio")  # the session category is lifted by the expansion + intent

    def test_expansion_adds_items_outside_the_als_pool(self) -> None:
        f = self.feats([ev(1, "audio", "cart"), ev(2, "audio")], cands=((1, 0.9), (2, 0.5)))
        no_exp = scorers.rank_point("als_session", f, CFG, catalog())
        exp = scorers.rank_point("als_session_expansion", f, CFG, catalog())
        self.assertEqual({i.product_id for i in no_exp.items}, {1, 2})
        self.assertTrue({4, 3, 7} <= {i.product_id for i in exp.items})  # audio list added
        self.assertEqual(scorers.target_rank(no_exp, 4), 0)  # outside the pool without expansion
        self.assertGreater(scorers.target_rank(exp, 4), 0)

    def test_session_intent_moves_the_shelf_and_decays_from_the_target_time(self) -> None:
        cands = ((1, 0.8), (3, 0.7), (2, 0.0))  # min-max over the pool: item 3 keeps 0.875 of the ALS range
        fresh = self.feats([ev(0.5, "audio", "cart")], cands=cands)
        base = scorers.rank_point("als_session", self.feats([], cands=cands), CFG, catalog())
        lifted = scorers.rank_point("als_session", fresh, CFG, catalog())
        self.assertEqual(base.items[0].product_id, 1)
        self.assertEqual(lifted.items[0].product_id, 3)  # the audio candidate wins with a fresh audio cart
        # two categories: the older one has decayed away at t_ref (half-life 10 min), the newer one dominates
        f = self.feats([ev(60, "phones", "cart"), ev(0.1, "audio")], cands=cands)
        self.assertGreater(scorers.rank_point("als_session", f, CFG, catalog()).shares["audio"], 0.9)

    def test_features_are_reused_for_several_configs(self) -> None:
        import dataclasses

        f = self.feats([ev(1, "audio", "cart")], cands=((1, 0.9), (3, 0.5)))
        heavy = dataclasses.replace(CFG, weights={"als": 0.1, "session_intent": 0.8, "popularity": 0.05, "brand": 0.05})
        light = dataclasses.replace(CFG, weights={"als": 0.9, "session_intent": 0.05, "popularity": 0.03, "brand": 0.02})
        self.assertEqual(scorers.rank_point("als_session", f, heavy, catalog()).items[0].product_id, 3)
        self.assertEqual(scorers.rank_point("als_session", f, light, catalog()).items[0].product_id, 1)

    def test_system_config_and_unknown_system(self) -> None:
        self.assertEqual(scorers.system_config("als", CFG).weights, scorers.ALS_ONLY_WEIGHTS)
        self.assertFalse(scorers.system_config("als_session", CFG).candidate_expansion)
        self.assertTrue(scorers.system_config("als_session_expansion", CFG).candidate_expansion)
        for system in scorers.SYSTEMS:
            self.assertEqual(scorers.system_config(system, CFG).decay_reference, "now")
        with self.assertRaises(ValueError):
            scorers.system_config("magic", CFG)

    def test_score_point_rows_and_dominant_category(self) -> None:
        f = self.feats([ev(2, "phones"), ev(1, "audio", "cart")])
        rows = scorers.score_point(scorers.SYSTEMS, f, 3, CFG, catalog(), top_k=3)
        self.assertEqual([r["system"] for r in rows], list(scorers.SYSTEMS))
        self.assertTrue(all(len(r["top_items"]) == 3 for r in rows))
        self.assertEqual(scorers.dominant_category([ev(2, "phones"), ev(1, "audio", "cart")], CFG.session_weights), "audio")
        self.assertEqual(scorers.dominant_category([ev(2, "b"), ev(1, "a")], CFG.session_weights), "a")  # tie -> key
        self.assertIsNone(scorers.dominant_category([], CFG.session_weights))


class PointsRuleTests(unittest.TestCase):
    def test_sampling_threshold_follows_the_recorded_rule(self) -> None:
        from adaptive_recommender.evaluation import points

        self.assertEqual(points.sampling_threshold(20_000), 1000)  # below the cap: every session is kept
        self.assertEqual(points.sampling_threshold(30_000), 1000)
        self.assertEqual(points.sampling_threshold(477_166), 62)  # the P6-A run: floor(1000 * 30000 / 477166)
        self.assertEqual(points.sampling_threshold(10_000_000), 3)
        self.assertEqual(points.sampling_threshold(10**9), 1)  # never zero
        self.assertEqual((points.TARGET_SESSIONS, points.MODULUS, points.MAX_POSITION), (30_000, 1000, 11))
        self.assertEqual(points.VALIDATION_END, "2019-11-08 00:00:00")  # validation Nov 1-7, test Nov 8-30


class GridAndTestGuardTests(unittest.TestCase):
    """P6-T5 grid and the test-split rules (frozen plan section 6)."""

    def test_grid_is_the_frozen_plan_grid(self) -> None:
        import json

        from adaptive_recommender.evaluation import grid_test

        base = json.loads((Path(__file__).resolve().parents[2] / "config" / "ranking.hypothesis.json").read_text(encoding="utf-8"))
        configs = grid_test.grid_configs(base)
        self.assertEqual(len(configs), 4 * 3 * 2 * 3)  # no negative w_als: nothing is skipped
        for _, raw, p in configs:
            self.assertAlmostEqual(sum(raw["weights"].values()), 1.0)
            scoring.parse_ranking_config(raw)  # every grid config is valid
            self.assertGreaterEqual(p["w_als"], 0.0)
        self.assertEqual({p["w_intent"] for _, _, p in configs}, {0.2, 0.35, 0.5, 0.65})
        self.assertEqual({p["half_life"] for _, _, p in configs}, {5, 10, 30})
        self.assertIn("wi0.35_wp0.1_wb0.05_hl10", {c[0] for c in configs})  # the hypothesis config is a grid point

    def test_choice_rule_and_tie_breaks(self) -> None:
        from adaptive_recommender.evaluation import grid_test

        rows = [{"config_id": "b", "ndcg10_all": 0.10, "ndcg10_category_shift": 0.05},
                {"config_id": "a", "ndcg10_all": 0.10, "ndcg10_category_shift": 0.05},
                {"config_id": "c", "ndcg10_all": 0.10, "ndcg10_category_shift": 0.06},
                {"config_id": "d", "ndcg10_all": 0.09, "ndcg10_category_shift": 0.99}]
        self.assertEqual(grid_test.choose_best(rows)["config_id"], "c")  # tie on NDCG@10 -> higher category_shift NDCG
        self.assertEqual(grid_test.choose_best(rows[:2])["config_id"], "a")  # full tie -> smaller config id
        self.assertEqual(grid_test.choose_best(rows[2:])["config_id"], "c")  # primary criterion first

    def test_test_split_is_refused_before_the_chosen_config_and_allowed_once_per_label(self) -> None:
        import json
        import tempfile

        from adaptive_recommender.evaluation import grid_test

        with tempfile.TemporaryDirectory() as tmp:
            t = Path(tmp)
            saved = (grid_test.CHOSEN_MARKER, grid_test.TEST_COUNTER)
            grid_test.CHOSEN_MARKER, grid_test.TEST_COUNTER = t / "chosen.json", t / "runs.json"
            chosen = t / "chosen_cfg.json"
            hyp = t / "hyp_cfg.json"
            chosen.write_text(json.dumps({"config_version": "v-chosen"}), encoding="utf-8")
            hyp.write_text(json.dumps({"config_version": "2026-11-29-hypothesis"}), encoding="utf-8")
            try:
                with self.assertRaises(PermissionError) as ctx:  # no chosen config yet: both labels are refused
                    grid_test.check_test_allowed("hypothesis", str(hyp))
                self.assertIn("before the chosen config exists", str(ctx.exception))
                grid_test.CHOSEN_MARKER.write_text(json.dumps({"config_version": "v-chosen"}), encoding="utf-8")
                with self.assertRaises(PermissionError):  # config file does not carry the chosen version
                    grid_test.check_test_allowed("chosen", str(hyp))
                with self.assertRaises(PermissionError):  # a chosen-version file is not the hypothesis
                    grid_test.check_test_allowed("hypothesis", str(chosen))
                counter = grid_test.check_test_allowed("chosen", str(chosen))
                self.assertEqual(counter["runs"], [])
                grid_test.TEST_COUNTER.write_text(json.dumps({"runs": [{"label": "chosen", "run_id": "r1"}]}), encoding="utf-8")
                with self.assertRaises(PermissionError) as again:  # exactly one test run per config
                    grid_test.check_test_allowed("chosen", str(chosen))
                self.assertIn("exactly one test run", str(again.exception))
                grid_test.check_test_allowed("hypothesis", str(hyp))  # the other label is still open
            finally:
                grid_test.CHOSEN_MARKER, grid_test.TEST_COUNTER = saved

    def test_time_to_adapt_counts_unreachable_explicitly(self) -> None:
        import pandas as pd

        from adaptive_recommender.evaluation import grid_test

        cat = scorers.Catalog({i: scorers.ProductMeta("audio" if i <= 5 else "tv", "b", 0.5) for i in range(1, 11)}, {}, [])
        rows = []
        for session, tops in (("s1", [[6, 7, 8, 9, 10], [1, 2, 3, 6, 7]]), ("s2", [[6, 7, 8, 9, 10], [6, 7, 8, 9, 10]])):
            for pos, top in enumerate(tops, start=2):
                rows.append({"point_id": f"{session}#{pos}", "user_session": session, "system": "als_session_expansion", "top_items": top})
        sessions = [{"user_session": "s1", "eventual_dominant": "audio"}, {"user_session": "s2", "eventual_dominant": "audio"}]
        out = grid_test.time_to_adapt(pd.DataFrame(rows), sessions, cat)["als_session_expansion"]
        self.assertEqual((out["sessions"], out["reached"], out["unreachable"]), (2, 1, 1))  # s2 never reaches 3 audio items
        self.assertEqual(out["median_prefix_length_reached"], 2)  # s1 at prefix length 2 (position 3)
        self.assertEqual(out["pct_reached_within_5_events"], 50.0)


if __name__ == "__main__":
    unittest.main()
