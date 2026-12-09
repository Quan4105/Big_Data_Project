"""P4-T2: tests for common/scoring.py (Plan 2 section 3.6)."""

from __future__ import annotations

import copy
import json
import math
import re
import unittest
from collections import namedtuple
from datetime import datetime, timedelta, timezone
from pathlib import Path

from adaptive_recommender.common import scoring as sc

ROOT = Path(__file__).resolve().parents[2]
RAW = json.loads((ROOT / "config" / "ranking.hypothesis.json").read_text(encoding="utf-8"))  # the unit expectations are written for the hypothesis weights
NOW = datetime(2026, 11, 30, 12, 0, 0, tzinfo=timezone.utc)
Prod = namedtuple("Prod", "category_key brand popularity_score")


def cfg(**changes) -> sc.RankingConfig:
    raw = copy.deepcopy(RAW)
    raw.update(changes)
    return sc.parse_ranking_config(raw)


def row(category: str, raw: float, minutes_ago: float = 0.0, t_ref: datetime = NOW) -> sc.SessionRow:
    t = t_ref - timedelta(minutes=minutes_ago)
    return sc.SessionRow(category, t, raw, t)


class ConfigTests(unittest.TestCase):
    def test_repo_config_is_valid(self) -> None:
        c = sc.load_ranking_config(ROOT / "config" / "ranking.hypothesis.json")
        self.assertEqual(c.config_version, "2026-11-29-hypothesis")
        self.assertAlmostEqual(sum(c.weights.values()), 1.0)
        self.assertEqual(c.intent_half_life_minutes, 10)
        live = sc.load_ranking_config(ROOT / "config" / "ranking.json")  # the serving config (D-30 replaced the hypothesis)
        self.assertAlmostEqual(sum(live.weights.values()), 1.0)
        self.assertNotEqual(live.config_version, c.config_version)

    def test_weights_must_sum_to_one(self) -> None:
        bad = copy.deepcopy(RAW)
        bad["weights"]["als"] = 0.40  # sum 0.90
        with self.assertRaises(sc.ScoringConfigError):
            sc.parse_ranking_config(bad)
        ok = copy.deepcopy(RAW)
        ok["weights"]["als"] += 5e-7  # inside the 1e-6 tolerance
        sc.parse_ranking_config(ok)

    def test_weight_keys_and_signs_validated(self) -> None:
        missing = copy.deepcopy(RAW)
        del missing["weights"]["brand"]
        with self.assertRaises(sc.ScoringConfigError):
            sc.parse_ranking_config(missing)
        negative = copy.deepcopy(RAW)
        negative["weights"].update({"als": 1.2, "brand": -0.2, "popularity": 0.0, "session_intent": 0.0})
        with self.assertRaises(sc.ScoringConfigError):
            sc.parse_ranking_config(negative)

    def test_bad_file_and_half_life(self) -> None:
        with self.assertRaises(sc.ScoringConfigError):
            sc.load_ranking_config(ROOT / "config" / "does-not-exist.json")
        with self.assertRaises(sc.ScoringConfigError):
            cfg(intent_half_life_minutes=0)


class DecayAndIntentTests(unittest.TestCase):
    def test_score_halves_after_one_half_life(self) -> None:
        c = cfg()
        (key, value), = sc.decay_rows([row("a", 8.0, minutes_ago=10)], NOW, c.intent_half_life_minutes)
        self.assertEqual(key, "a")
        self.assertAlmostEqual(value, 4.0, places=9)
        (_, quarter), = sc.decay_rows([row("a", 8.0, minutes_ago=20)], NOW, c.intent_half_life_minutes)
        self.assertAlmostEqual(quarter, 2.0, places=9)

    def test_future_rows_are_not_amplified(self) -> None:
        (_, value), = sc.decay_rows([row("a", 3.0, minutes_ago=-5)], NOW, 10)  # row 5 min after t_ref
        self.assertAlmostEqual(value, 3.0)

    def test_empty_and_all_zero_intent(self) -> None:
        c = cfg()
        self.assertEqual(sc.intent_shares([], NOW, c), {})
        self.assertEqual(sc.intent_shares([row("a", 0.0)], NOW, c), {})

    def test_negative_raw_intent_clamps_to_zero(self) -> None:
        c = cfg()
        shares = sc.intent_shares([row("a", -3.0), row("b", 2.0)], NOW, c)  # remove_from_cart
        self.assertEqual(shares, {"b": 1.0})
        self.assertEqual(sc.intent_shares([row("a", -3.0)], NOW, c), {})

    def test_shares_are_proportional_and_sum_to_one(self) -> None:
        c = cfg()
        shares = sc.intent_shares([row("a", 3.0), row("b", 1.0), row("a", 4.0, minutes_ago=0)], NOW, c)
        self.assertAlmostEqual(sum(shares.values()), 1.0)
        self.assertAlmostEqual(shares["a"], 7.0 / 8.0)

    def test_rows_of_one_category_are_summed_before_clamping(self) -> None:
        c = cfg()
        shares = sc.intent_shares([row("a", 4.0), row("a", -3.0), row("b", 0.5)], NOW, c)  # a = 1.0, b = 0.5
        self.assertAlmostEqual(shares["a"], 2.0 / 3.0)

    def test_reference_time_modes(self) -> None:
        old = [row("a", 1.0, minutes_ago=3 * 24 * 60)]
        recent = [row("a", 1.0, minutes_ago=5)]
        self.assertEqual(sc.resolve_t_ref(old, NOW, "auto"), old[0].last_event_time)
        self.assertEqual(sc.resolve_t_ref(recent, NOW, "auto"), NOW)
        self.assertEqual(sc.resolve_t_ref(old, NOW, "now"), NOW)
        self.assertEqual(sc.resolve_t_ref(recent, NOW, "event_time"), recent[0].last_event_time)
        self.assertEqual(sc.resolve_t_ref([], NOW, "event_time"), NOW)
        mixed = old + recent  # one recent row -> "auto" uses now
        self.assertEqual(sc.resolve_t_ref(mixed, NOW, "auto"), NOW)


class NormalizeAndExpansionTests(unittest.TestCase):
    def test_minmax_cases(self) -> None:
        self.assertEqual(sc.normalize_minmax([]), [])
        self.assertEqual(sc.normalize_minmax([None, None]), [0.0, 0.0])
        self.assertEqual(sc.normalize_minmax([0.5, 0.5, None]), [1.0, 1.0, 0.0])  # all equal -> 1.0, missing -> 0
        self.assertEqual(sc.normalize_minmax([2.0, 4.0, 3.0, None]), [0.0, 1.0, 0.5, 0.0])

    def test_expansion_only_for_categories_with_enough_share(self) -> None:
        c = cfg()
        shares = {"a": 0.55, "b": 0.30, "c": 0.15}  # c < 0.2, and only top 2 are expanded anyway
        popular = {"a": [10, 11], "b": [20], "c": [30]}
        out = sc.expand_candidates([sc.ScoreCandidate(1, 0.9)], shares, popular, c)
        self.assertEqual([x.product_id for x in out], [1, 10, 11, 20])
        self.assertTrue(all(x.from_expansion and x.als_score is None for x in out[1:]))
        low = sc.expand_candidates([], {"a": 0.19, "b": 0.19}, popular, c)
        self.assertEqual(low, [])

    def test_expansion_limits_top_categories_dedupes_and_can_be_disabled(self) -> None:
        c = cfg(expansion_per_category=2)
        shares = {"a": 0.4, "b": 0.3, "c": 0.3}
        out = sc.expand_candidates([sc.ScoreCandidate(10, 0.5)], shares, {"a": [10, 11, 12], "b": [20, 21], "c": [30]}, c)
        self.assertEqual([x.product_id for x in out], [10, 11, 20, 21])  # 10 not duplicated, c is not in the top 2
        self.assertEqual(sc.expand_candidates([], shares, {"a": [1]}, cfg(candidate_expansion=False)), [])


class ScoringTests(unittest.TestCase):
    def setUp(self) -> None:
        self.c = cfg()
        self.products = {
            1: Prod("phones", "apple", 0.9),
            2: Prod("phones", "samsung", 0.1),
            3: Prod("audio", "sony", 0.5),
        }

    def test_score_formula_and_components(self) -> None:
        cands = [sc.ScoreCandidate(1, 4.0), sc.ScoreCandidate(3, 2.0)]
        items = sc.score_items(cands, self.products, {"phones": 0.6, "audio": 0.4}, {"apple": 0.5}, self.c, "known_user")
        by_id = {i.product_id: i for i in items}
        w = self.c.weights
        expected1 = w["als"] * 1.0 + w["session_intent"] * 0.6 + w["popularity"] * 0.9 + w["brand"] * 0.5
        expected3 = w["als"] * 0.0 + w["session_intent"] * 0.4 + w["popularity"] * 0.5 + w["brand"] * 0.0
        self.assertAlmostEqual(by_id[1].score, expected1)
        self.assertAlmostEqual(by_id[3].score, expected3)
        self.assertEqual(by_id[1].components, {"als": 1.0, "session_intent": 0.6, "popularity": 0.9, "brand": 0.5})
        self.assertEqual([i.rank for i in items], [1, 2])

    def test_deterministic_tie_break_by_product_id(self) -> None:
        products = {7: Prod("x", None, 0.5), 3: Prod("x", None, 0.5), 5: Prod("x", None, 0.5)}
        cands = [sc.ScoreCandidate(7, 1.0), sc.ScoreCandidate(3, 1.0), sc.ScoreCandidate(5, 1.0)]
        items = sc.score_items(cands, products, {}, {}, self.c, "known_user")
        self.assertEqual([i.product_id for i in items], [3, 5, 7])
        again = sc.score_items(list(reversed(cands)), products, {}, {}, self.c, "known_user")
        self.assertEqual([i.product_id for i in again], [3, 5, 7])

    def test_missing_product_metadata_scores_zero_components(self) -> None:
        items = sc.score_items([sc.ScoreCandidate(99, 1.0)], {}, {"x": 1.0}, {"b": 1.0}, self.c, "known_user")
        self.assertEqual(items[0].components, {"als": 1.0, "session_intent": 0.0, "popularity": 0.0, "brand": 0.0})

    def test_reason_is_the_largest_weighted_contribution(self) -> None:
        w = {"als": 0.5, "session_intent": 0.35, "popularity": 0.1, "brand": 0.05}
        r = sc._reason
        self.assertEqual(r({"als": 1.0, "session_intent": 0.2, "popularity": 0.1, "brand": 0.0}, w, False), "long_term_preference")
        self.assertEqual(r({"als": 0.1, "session_intent": 1.0, "popularity": 0.1, "brand": 0.0}, w, False), "session_intent")
        self.assertEqual(r({"als": 0.0, "session_intent": 0.0, "popularity": 1.0, "brand": 0.5}, w, False), "popular")
        self.assertEqual(r({"als": 0.0, "session_intent": 0.0, "popularity": 0.0, "brand": 1.0}, w, False), "brand_affinity")
        self.assertEqual(r({"als": 0.0, "session_intent": 1.0, "popularity": 0.1, "brand": 0.0}, w, True), "session_category_popular")
        self.assertEqual(r({c: 0.0 for c in sc.COMPONENTS}, w, False), "popular")  # nothing contributes
        self.assertEqual(r({"als": 0.7, "session_intent": 1.0, "popularity": 0.0, "brand": 0.0}, w, False), "long_term_preference")  # exact tie (0.35 each) -> als first

    def test_routes(self) -> None:
        self.assertEqual(sc.choose_route(True, {}), "known_user")
        self.assertEqual(sc.choose_route(True, {"a": 1.0}), "known_user")
        self.assertEqual(sc.choose_route(False, {"a": 1.0}), "session_only")
        self.assertEqual(sc.choose_route(False, {}), "global_popular")

    def test_session_only_redistributes_the_als_weight(self) -> None:
        w = sc.effective_weights(self.c, "session_only")
        self.assertEqual(w["als"], 0.0)
        self.assertAlmostEqual(sum(w.values()), 1.0)
        self.assertAlmostEqual(w["session_intent"] / w["popularity"], self.c.weights["session_intent"] / self.c.weights["popularity"])
        self.assertEqual(sc.effective_weights(self.c, "known_user"), dict(self.c.weights))
        self.assertEqual(sc.effective_weights(self.c, "global_popular")["popularity"], 1.0)

    def test_exclude_purchased_in_session_flag(self) -> None:
        cands = [sc.ScoreCandidate(1, 1.0), sc.ScoreCandidate(2, 0.5)]
        keep = sc.score_items(cands, self.products, {}, {}, self.c, "known_user", purchased=[1])
        self.assertEqual({i.product_id for i in keep}, {1, 2})  # default false
        drop = sc.score_items(cands, self.products, {}, {}, cfg(exclude_purchased_in_session=True), "known_user", purchased=[1])
        self.assertEqual([i.product_id for i in drop], [2])

    def test_empty_candidates(self) -> None:
        self.assertEqual(sc.score_items([], self.products, {}, {}, self.c, "known_user"), [])


class RequestTests(unittest.TestCase):
    def test_session_only_request_uses_expansion_and_global_pool(self) -> None:
        c = cfg()
        products = {1: Prod("phones", "apple", 0.9), 2: Prod("phones", "x", 0.2), 3: Prod("audio", "y", 1.0)}
        rows = [row("phones", 4.0)]
        out = sc.rank_request([], products, rows, {}, {"phones": [1, 2]}, [3, 1], c, NOW, limit=2)
        self.assertEqual(out.route, "session_only")
        self.assertEqual(out.shares, {"phones": 1.0})
        self.assertEqual(len(out.items), 2)  # limit applied
        self.assertEqual(out.items[0].product_id, 1)  # intent 1.0 + popularity 0.9 beats the global leader 3
        self.assertEqual(out.items[0].components["als"], 0.0)

    def test_global_popular_request_orders_by_popularity(self) -> None:
        c = cfg()
        products = {1: Prod("a", None, 0.2), 2: Prod("b", None, 0.9), 3: Prod("c", None, 0.5)}
        out = sc.rank_request([], products, [], {}, {}, [1, 2, 3], c, NOW, limit=10)
        self.assertEqual(out.route, "global_popular")
        self.assertEqual([i.product_id for i in out.items], [2, 3, 1])
        self.assertTrue(all(i.reason == "popular" for i in out.items))

    def test_known_user_request_does_not_pull_the_global_pool(self) -> None:
        c = cfg()
        products = {1: Prod("a", None, 0.1), 9: Prod("z", None, 1.0)}
        out = sc.rank_request([sc.ScoreCandidate(1, 3.0)], products, [], {}, {}, [9], c, NOW, limit=5)
        self.assertEqual(out.route, "known_user")
        self.assertEqual([i.product_id for i in out.items], [1])


class AggregationTests(unittest.TestCase):
    def test_windows_are_epoch_aligned_and_weighted(self) -> None:
        w = RAW["session_weights"]
        t0 = datetime(2026, 11, 30, 12, 0, 5, tzinfo=timezone.utc)
        events = [
            {"user_key": "u", "user_session": "s", "category_key": "a", "event_type": "view", "event_time": t0},
            {"user_key": "u", "user_session": "s", "category_key": "a", "event_type": "cart", "event_time": t0 + timedelta(minutes=10)},
            {"user_key": "u", "user_session": "s", "category_key": "a", "event_type": "view", "event_time": t0 + timedelta(minutes=31)},
            {"user_key": "u", "user_session": "s", "category_key": "b", "event_type": "remove_from_cart", "event_time": t0},
            {"user_key": "u", "user_session": "s", "category_key": "b", "event_type": "unknown", "event_time": t0},
        ]
        rows = sc.aggregate_events_to_windows(events, 30, w)
        by = {(r["category_key"], r["window_start"].isoformat()): r for r in rows}
        a0 = by[("a", "2026-11-30T12:00:00+00:00")]
        self.assertEqual((a0["raw_score"], a0["event_count"]), (5.0, 2))  # view 1 + cart 4
        self.assertEqual(a0["last_event_time"], t0 + timedelta(minutes=10))
        self.assertEqual(by[("a", "2026-11-30T12:30:00+00:00")]["raw_score"], 1.0)
        self.assertEqual(by[("b", "2026-11-30T12:00:00+00:00")]["raw_score"], -3.0)  # unknown type weighs 0
        self.assertEqual(sc.aggregate_events_to_windows([], 30, w), [])


class GlobalPopularWeightsTests(unittest.TestCase):
    """P4A-C1: global_popular redistributes over popularity + brand when the user has brand shares."""

    def test_weights_with_and_without_brand(self) -> None:
        c = cfg()
        with_brand = sc.effective_weights(c, "global_popular", has_brand=True)
        self.assertEqual((with_brand["als"], with_brand["session_intent"]), (0.0, 0.0))
        self.assertAlmostEqual(with_brand["popularity"], 0.10 / 0.15)
        self.assertAlmostEqual(with_brand["brand"], 0.05 / 0.15)
        self.assertAlmostEqual(sum(with_brand.values()), 1.0)
        for without in (sc.effective_weights(c, "global_popular"), sc.effective_weights(c, "global_popular", False)):
            self.assertEqual(without, {"als": 0.0, "session_intent": 0.0, "popularity": 1.0, "brand": 0.0})

    def test_zero_pop_and_brand_weights_fall_back_to_popularity_only(self) -> None:
        raw = copy.deepcopy(RAW)
        raw["weights"] = {"als": 0.6, "session_intent": 0.4, "popularity": 0.0, "brand": 0.0}
        c = sc.parse_ranking_config(raw)
        self.assertEqual(sc.effective_weights(c, "global_popular", has_brand=True)["popularity"], 1.0)

    def test_brand_shares_change_the_global_ranking(self) -> None:
        c = cfg()
        products = {1: Prod("a", "apple", 0.50), 2: Prod("b", "other", 0.55)}
        cands = [sc.ScoreCandidate(1, None), sc.ScoreCandidate(2, None)]
        plain = sc.score_items(cands, products, {}, {}, c, "global_popular")
        self.assertEqual([i.product_id for i in plain], [2, 1])  # popularity only
        liked = sc.score_items(cands, products, {}, {"apple": 1.0}, c, "global_popular")
        self.assertEqual([i.product_id for i in liked], [1, 2])  # 0.5*(2/3) + 1.0*(1/3) beats 0.55*(2/3)
        self.assertAlmostEqual(liked[0].score, 0.50 * (0.10 / 0.15) + 1.0 * (0.05 / 0.15))

    def test_known_user_without_candidates_uses_brand_in_request(self) -> None:
        c = cfg()
        products = {1: Prod("a", "apple", 0.50), 2: Prod("b", "other", 0.55)}
        out = sc.rank_request([], products, [], {"apple": 1.0}, {}, [2, 1], c, NOW, limit=5)
        self.assertEqual(out.route, "global_popular")
        self.assertEqual(out.items[0].product_id, 1)
        anon = sc.rank_request([], products, [], {}, {}, [2, 1], c, NOW, limit=5)
        self.assertEqual(anon.items[0].product_id, 2)  # anonymous: popularity only

    def test_precomputed_shares_are_used_not_recomputed(self) -> None:
        c = cfg()
        products = {1: Prod("a", None, 0.1)}
        out = sc.rank_request([sc.ScoreCandidate(1, 1.0)], products, [row("zzz", 5.0)], {}, {}, [], c, NOW, limit=1,
                              shares={"a": 1.0})
        self.assertEqual(out.shares, {"a": 1.0})
        self.assertEqual(out.items[0].components["session_intent"], 1.0)


class SingleSourceTests(unittest.TestCase):
    def test_no_other_module_combines_weights(self) -> None:
        """The old reranker constants are gone and only scoring.py reads the weights."""
        offenders = []
        for path in (ROOT / "src").rglob("*.py"):
            if path.name == "scoring.py":
                continue
            text = path.read_text(encoding="utf-8")
            if re.search(r"DEFAULT_WEIGHTS|category_boost|cfg\.weights|config\.weights|\[\"weights\"\]", text):
                offenders.append(str(path.relative_to(ROOT)))
        self.assertEqual(offenders, [])
        self.assertTrue(math.isfinite(sc.decay_factor(1.0, 10.0)))


if __name__ == "__main__":
    unittest.main()
