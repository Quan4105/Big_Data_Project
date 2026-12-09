"""P3 Part B unit tests: ALS job, ALS gate, replay export, serving publisher (no Cassandra needed)."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from tests.spark_support import HAS_SPARK


class PureTests(unittest.TestCase):
    def test_grid_is_d18_and_rank16_first(self) -> None:
        from adaptive_recommender.batch import train_als

        g = train_als.grid()
        self.assertEqual(len(g), 4)
        self.assertEqual({(x["rank"], x["regParam"]) for x in g}, {(16, 0.01), (16, 0.1), (32, 0.01), (32, 0.1)})
        self.assertTrue(all(x["alpha"] == 10.0 and x["maxIter"] == 10 for x in g))
        self.assertEqual([x["rank"] for x in g[:2]], [16, 16])  # the 20-minute fallback drops the rank-32 tail
        self.assertEqual((train_als.K, train_als.TOP_N, train_als.MIN_INTERACTIONS, train_als.SEED), (10, 50, 3, 42))

    def test_replay_order_check(self) -> None:
        from adaptive_recommender.batch import export_replay as er

        self.assertTrue(er.is_sorted([("a", "1"), ("a", "2"), ("b", "0")]))
        self.assertFalse(er.is_sorted([("a", "2"), ("a", "1")]))

    def test_write_ordered_single_file_and_sha(self) -> None:
        import pandas as pd

        from adaptive_recommender.batch import export_replay as er

        pdf = pd.DataFrame({"event_id": ["a", "b"], "event_time": ["2019-11-01 00:00:00", "2019-11-01 00:00:00"],
                            "product_id": [1, 2]})
        with tempfile.TemporaryDirectory() as tmp:
            info = er.write_ordered(pdf, Path(tmp) / "day=01" / "events.parquet")
            self.assertEqual(info["rows"], 2)
            self.assertTrue(info["sorted"])
            self.assertEqual(len(info["sha256"]), 64)
            bad = er.write_ordered(pdf.iloc[::-1], Path(tmp) / "day=02" / "events.parquet")
            self.assertFalse(bad["sorted"])  # reversed event_id order is detected
            self.assertEqual(len(list((Path(tmp) / "day=01").iterdir())), 1)

    def test_publisher_truncates_only_the_four_tables(self) -> None:
        from adaptive_recommender.batch import publish_serving as ps

        self.assertEqual(set(ps.PUBLISHED_TABLES), {"recommendation_candidates", "product_stats",
                                                    "category_popularity", "user_brand_affinity"})
        self.assertNotIn("session_intent", ps.PUBLISHED_TABLES)
        self.assertNotIn("live_recommendations", ps.PUBLISHED_TABLES)


@unittest.skipUnless(HAS_SPARK, "pyspark not installed (runs in spark-runner)")
class ReplayReadBackTests(unittest.TestCase):
    """P3-C1: a replay file written by export_replay must be readable by Spark 3.5 (no TIMESTAMP(NANOS))."""

    def test_spark_reads_written_file(self) -> None:
        import pandas as pd
        import pyarrow.parquet as pq

        from adaptive_recommender.batch import export_replay as er
        from tests.spark_support import lake_spark

        pdf = pd.DataFrame({"event_id": ["a", "b"], "event_time": ["2019-11-01 00:00:00", "2019-11-01 00:00:01"],
                            "product_id": [1, 2]})
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "day=01" / "events.parquet"
            info = er.write_ordered(pdf, path)
            self.assertEqual(info["event_time_type"], "timestamp[us]")
            self.assertEqual(str(pq.read_schema(path).field("event_time").type), "timestamp[us]")
            rows = lake_spark().read.parquet(str(path)).orderBy("event_id").collect()
            self.assertEqual([r["event_id"] for r in rows], ["a", "b"])
            self.assertEqual(str(rows[1]["event_time"]), "2019-11-01 00:00:01")


@unittest.skipUnless(HAS_SPARK, "pyspark not installed (runs in spark-runner)")
class AlsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        from adaptive_recommender.batch import lake
        from tests.spark_support import lake_spark

        cls.spark = lake_spark()
        cls.tables = lake.LakeTables("lake", prefix="tb_")

    def _feedback(self, rows):
        return self.spark.createDataFrame(rows, "user_id string, product_id bigint, rating double, interactions long")

    def test_index_mappings_are_dataframes_and_skip_unknown(self) -> None:
        from adaptive_recommender.batch import train_als

        fb = self._feedback([("u1", 10, 1.0, 1), ("u1", 11, 3.0, 2), ("u2", 10, 5.0, 3)])
        indexed, users, items, _ = train_als.index_frames(fb)
        self.assertTrue(hasattr(users, "toPandas") and hasattr(items, "toPandas"))
        self.assertEqual(users.count(), 2)
        self.assertEqual(items.count(), 2)
        self.assertEqual(indexed.count(), 3)

    def test_tune_refit_publish_gate_and_reload(self) -> None:
        from adaptive_recommender.batch import build_gold, lake, quality, train_als

        rows_train, rows_val = [], []
        for u in range(40):
            for p in range(12):
                if (u + p) % 3 == 0:
                    rows_train.append((f"u{u}", 100 + p, 1.0 + (p % 3), 2))
            rows_val.append((f"u{u}", 100 + (u % 12), 1.0, 1))
        train, val = self._feedback(rows_train), self._feedback(rows_val)
        tuning = train_als.tune(self.spark, train, val)
        self.assertEqual(len([p for p in tuning["points"] if "ndcgAtK" in p]), 4)
        self.assertIn(tuning["best"]["rank"], (16, 32))
        self.assertGreater(tuning["validation_users"], 0)

        # gold run G1 with the tables the ALS gate reads, then publish and gate the ALS run
        lake.ensure_namespaces(self.spark, self.tables, ["gold"])
        ts = lake.utc_now()
        products = self.spark.createDataFrame([(100 + p,) for p in range(12)], "product_id bigint")
        profiles = self.spark.createDataFrame([(f"u{u}", 5) for u in range(40)], "user_id string, total_events long")
        build_gold.write_gold(self.spark, self.tables, "product_stats", products, "G1", "S10", ts)
        build_gold.write_gold(self.spark, self.tables, "user_profiles", profiles, "G1", "S10", ts)
        quality.record(self.spark, self.tables, "G1", "gold", [quality.CheckResult("t", "PASS", "0", "0")])
        full = self._feedback(rows_train + rows_val)
        with tempfile.TemporaryDirectory() as tmp:
            model_root = Path(tmp).as_uri()
            best = {**tuning["best"], "maxIter": 3}
            info = train_als.refit_and_publish(self.spark, self.tables, full, best, "A1", "G1", model_root, ts)
            self.assertTrue(info["model_reload_ok"])
            self.assertGreater(info["candidate_rows"], 0)
            gate = quality.run_als_checks(self.spark, self.tables, "A1", model_root)
            self.assertTrue(gate["passed"], gate)
            names = {r["check"] for r in gate["results"]}
            self.assertIn("model_reloads", names)
            self.assertIn("candidate_product_in_product_stats", names)
            again = quality.als_check_results(self.spark, self.tables, "A1", model_root)
            self.assertEqual(sorted(r.check for r in again), sorted(names))  # same checks every time
            # a candidate whose product is not in product_stats fails the gate (fail closed)
            self.spark.sql(f"INSERT INTO {self.tables.gold('als_candidates')} "
                           f"SELECT 'u0', 99, 999999, 0.1, 'A1', 'G1', 'A1', 'S10', current_timestamp()")
            bad = quality.run_als_checks(self.spark, self.tables, "A1", model_root)
            self.assertFalse(bad["passed"])
            self.assertFalse(quality.gate_status(self.spark, self.tables, "A1", "als")["passed"])


@unittest.skipUnless(HAS_SPARK, "pyspark not installed (runs in spark-runner)")
class GlobalPopularPublishTests(unittest.TestCase):
    """P4A-C2: the publisher adds the global Top-200 to the category_popularity projection."""

    @classmethod
    def setUpClass(cls) -> None:
        from adaptive_recommender.batch import build_gold, lake
        from tests.spark_support import lake_spark

        cls.spark = lake_spark()
        cls.tables = lake.LakeTables("lake", prefix="tg_")
        lake.ensure_namespaces(cls.spark, cls.tables, ["gold"])
        cls.ts = lake.utc_now()
        n = 250  # more products than GLOBAL_POPULAR_SIZE; popularity falls with the id, two products tie on events
        products = [(p, 7, "c", f"cat{p % 3}", "b", 100 - p % 50, 1, 1.0, round(1.0 - p / 1000.0, 6), float(p), 0.0)
                    for p in range(1, n + 1)]
        cls.ps = cls.spark.createDataFrame(
            products, "product_id bigint, category_id bigint, category_code string, category_key string, brand string, "
                      "event_count bigint, unique_users bigint, average_price double, popularity_score double, "
                      "weighted_count double, _x double").drop("_x")
        w = build_gold.write_gold
        w(cls.spark, cls.tables, "product_stats", cls.ps, "G1", "S10", cls.ts)
        w(cls.spark, cls.tables, "category_popularity", cls.spark.createDataFrame(
            [("cat0", 1, 3, 3.0, 0.5), ("cat1", 1, 4, 4.0, 0.4)],
            "category_key string, rank int, product_id bigint, weighted_count double, popularity_score double"),
          "G1", "S10", cls.ts)
        w(cls.spark, cls.tables, "user_brand_affinity", cls.spark.createDataFrame(
            [("u", 1, "b", 2.0, 1.0)], "user_id string, brand_rank int, brand string, weighted double, share double"),
          "G1", "S10", cls.ts)
        w(cls.spark, cls.tables, "als_candidates", cls.spark.createDataFrame(
            [("u", 1, 3, 0.5, "A1", "G1")],
            "user_id string, rank int, product_id bigint, als_score double, model_run_id string, gold_run_id string"),
          "A1", "S10", cls.ts)

    def test_global_rows_are_the_top_200_in_serving_order(self) -> None:
        from adaptive_recommender.batch import publish_serving as ps
        from adaptive_recommender.common.lake_rules import GLOBAL_CATEGORY_KEY, GLOBAL_POPULAR_SIZE

        gold_ps = self.spark.table(self.tables.gold("product_stats")).where("run_id = 'G1'")
        rows = ps.global_popular_rows(self.spark, gold_ps).collect()
        self.assertEqual(len(rows), GLOBAL_POPULAR_SIZE)
        self.assertEqual({r["category_key"] for r in rows}, {GLOBAL_CATEGORY_KEY})
        self.assertEqual([r["rank"] for r in rows], list(range(1, GLOBAL_POPULAR_SIZE + 1)))
        self.assertEqual([r["product_id"] for r in rows][:3], [1, 2, 3])  # highest popularity first
        pops = [r["popularity_score"] for r in rows]
        self.assertEqual(pops, sorted(pops, reverse=True))

    def test_projection_is_gold_rows_plus_200(self) -> None:
        from adaptive_recommender.batch import publish_serving as ps

        frames = ps.projections(self.spark, self.tables, "G1", "A1")
        cp = frames["category_popularity"]
        self.assertEqual(cp.count(), 2 + 200)
        self.assertEqual(cp.where("category_key = '__global__'").count(), 200)
        self.assertEqual(cp.where("category_key = 'cat0'").count(), 1)
        self.assertEqual(frames["recommendation_candidates"].columns,
                         ["user_id", "rank", "product_id", "als_score", "model_run_id", "updated_at"])


if __name__ == "__main__":
    unittest.main()
