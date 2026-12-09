"""P3-T1..T4 on a tiny local Iceberg warehouse (spark-runner; skipped where pyspark is missing)."""

from __future__ import annotations

import unittest
from datetime import datetime, timezone

from tests.spark_support import HAS_SPARK

HEADER = "event_time,event_type,product_id,category_id,category_code,brand,price,user_id,user_session"
# user ids chosen so that the string hash and the bigint hash give different buckets (checked in a test)
OCT = [
    "2019-10-01 00:00:00 UTC,view,1,10,electronics.phone,apple,100.0,101,s1",
    "2019-10-01 00:01:00 UTC,view,1,10,electronics.phone,apple,100.0,101,s1",
    "2019-10-01 00:01:00 UTC,view,1,10,electronics.phone,apple,100.0,101,s1",  # exact duplicate
    "2019-10-01 00:01:00 UTC,view,1,10,electronics.phone,apple,99.0,101,s1",   # same natural key, other price
    "2019-10-01 00:05:00 UTC,cart,2,20,,samsung,50.0,101,s1",
    "2019-10-02 10:00:00 UTC,view,3,30,,,0,202,s2",
    "2019-10-02 10:05:00 UTC,purchase,2,20,,samsung,50.0,202,s2",
    "2019-10-03 00:00:00 UTC,view,4,10,electronics.phone,xiaomi,10.0,303,",     # null session -> valid (D-24)
    "2019-10-31 23:59:59 UTC,view,5,40,appliances.kettle,bosch,20.0,404,s4",
    "not-a-time,view,4,10,electronics.phone,xiaomi,10.0,505,s5",                 # unparseable_event_time
    "2019-10-04 00:00:00 UTC,click,4,10,electronics.phone,xiaomi,10.0,505,s5",  # invalid_event_type
    "2019-10-04 00:00:00 UTC,view,0,10,electronics.phone,xiaomi,10.0,505,s5",   # invalid_product_id
    "2019-10-04 00:00:00 UTC,view,4,10,electronics.phone,xiaomi,-1.0,505,s5",   # negative_price
    "2019-10-04 00:00:00 UTC,view,4,10,electronics.phone,xiaomi,10.0,,s5",      # missing_user_id
]
VALID_ROWS = 9


@unittest.skipUnless(HAS_SPARK, "pyspark not installed (runs in spark-runner)")
class LakeJobTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        from adaptive_recommender.batch import build_bronze, build_silver, lake
        from tests.spark_support import lake_spark, warehouse_tmp

        cls.spark = lake_spark()
        cls.tables = lake.LakeTables("lake", prefix="tl_")
        csv = warehouse_tmp() / "2019-Oct.csv"
        csv.write_text(HEADER + "\n" + "\n".join(OCT) + "\n", encoding="utf-8")
        cls.csv = str(csv)
        cls.bronze1 = build_bronze.ingest_file(cls.spark, cls.tables, cls.csv, "2019-Oct.csv", "B1")
        cls.silver1 = build_silver.build_month(cls.spark, cls.tables, "10", "R1")

    # ---------------------------------------------------------------- Bronze
    def test_bronze_rows_and_strings(self) -> None:
        self.assertEqual(self.bronze1["rows"], len(OCT))
        types = {f.name: f.dataType.simpleString() for f in self.spark.table(self.tables.bronze).schema.fields}
        for c in HEADER.split(","):
            self.assertEqual(types[c], "string")
        self.assertEqual(self.spark.table(self.tables.bronze).where("price = '100.0'").count(), 3)

    def test_bronze_refuses_reload_then_replace_makes_new_snapshot(self) -> None:
        from adaptive_recommender.batch import build_bronze, lake

        before = len(lake.snapshots(self.spark, self.tables.bronze))
        with self.assertRaises(build_bronze.BronzeExists):
            build_bronze.ingest_file(self.spark, self.tables, self.csv, "2019-Oct.csv", "B2")
        info = build_bronze.ingest_file(self.spark, self.tables, self.csv, "2019-Oct.csv", "B3", replace=True)
        self.assertEqual(info["rows"], len(OCT))
        self.assertEqual(info["replaced_rows"], len(OCT))
        snaps = lake.snapshots(self.spark, self.tables.bronze)
        self.assertGreater(len(snaps), before)
        self.assertEqual(snaps[-1]["operation"], "append")
        self.assertEqual(self.spark.table(self.tables.bronze).where("_job_id = 'B3'").count(), len(OCT))

    # ---------------------------------------------------------------- Silver
    def test_reconciliation_and_reasons(self) -> None:
        from adaptive_recommender.batch import build_silver

        rec = build_silver.reconcile(self.silver1, None)
        self.assertTrue(rec["bronze_eq_silver_plus_invalid"])
        self.assertEqual(rec["silver_rows"], VALID_ROWS)
        self.assertEqual(rec["invalid_rows"], 5)
        self.assertEqual(self.silver1["invalid_by_reason"], {
            "unparseable_event_time": 1, "invalid_event_type": 1, "invalid_product_id": 1, "negative_price": 1,
            "missing_user_id": 1})

    def test_duplicates_kept_with_distinct_ordinals(self) -> None:
        s = self.silver1["silver"]
        self.assertEqual(s["natural_key_dup_surplus"], 2)  # three rows share one natural key
        self.assertEqual(s["exact_dup_surplus"], 1)        # only one is identical in all 9 columns
        ids = [r[0] for r in self.spark.table(self.tables.silver).select("event_id").collect()]
        self.assertEqual(len(ids), len(set(ids)))
        ords = sorted(r[0] for r in self.spark.table(self.tables.silver)
                      .where("user_id = '101' AND event_time = TIMESTAMP'2019-10-01 00:01:00'").select("dup_ordinal").collect())
        self.assertEqual(ords, [1, 2, 3])

    def test_event_id_matches_python_reference_and_null_session(self) -> None:
        from adaptive_recommender.common.lake_rules import natural_event_id

        row = self.spark.table(self.tables.silver).where("user_id = '303'").collect()[0]
        self.assertIsNone(row["user_session"])
        expected = natural_event_id("303", None, datetime(2019, 10, 3, tzinfo=timezone.utc), "view", 4, 1)
        self.assertEqual(row["event_id"], expected)
        self.assertEqual(row["category_key"], "electronics.phone")
        nocode = self.spark.table(self.tables.silver).where("product_id = 3").collect()[0]
        self.assertEqual(nocode["category_key"], "cid:30")

    def test_sample_bucket_hashes_the_user_id_string(self) -> None:
        """P2-C1: Silver bucket == pmod(xxhash64(<string>), 100), which differs from the bigint hash."""
        from adaptive_recommender.batch import profile_dataset
        from adaptive_recommender.common import lake_rules

        self.assertIs(profile_dataset.BUCKET_EXPR, lake_rules.BUCKET_EXPR)
        got = {r["user_id"]: r["sample_bucket"] for r in
               self.spark.table(self.tables.silver).select("user_id", "sample_bucket").distinct().collect()}
        differs = 0
        for uid, bucket in got.items():
            s, b = self.spark.sql(f"SELECT pmod(xxhash64('{uid}'), 100), pmod(xxhash64(CAST('{uid}' AS BIGINT)), 100)"
                                  ).collect()[0]
            self.assertEqual(bucket, s, uid)
            differs += int(s != b)
        self.assertGreater(differs, 0, "fixture must contain an id whose string and bigint buckets differ")

    def test_rerun_is_idempotent(self) -> None:
        from adaptive_recommender.batch import build_silver

        before = self.spark.table(self.tables.silver).count()
        ids_before = sorted(r[0] for r in self.spark.table(self.tables.silver).select("event_id").collect())
        info = build_silver.build_month(self.spark, self.tables, "10", "R2")
        self.assertEqual(self.spark.table(self.tables.silver).count(), before)
        self.assertEqual(self.spark.table(self.tables.silver).where("_silver_run_id = 'R1'").count(), 0)
        self.assertEqual(sorted(r[0] for r in self.spark.table(self.tables.silver).select("event_id").collect()), ids_before)
        self.assertEqual(self.spark.table(self.tables.invalid).count(), 5)
        self.assertTrue(build_silver.reconcile(info, None)["ok"])
        type(self).silver_run = "R2"

    # ---------------------------------------------------------------- quality + Gold
    def test_zz_gate_then_gold(self) -> None:
        from adaptive_recommender.batch import build_gold, build_silver, quality

        run = getattr(self, "silver_run", "R1")
        if run == "R1":  # test order safety: make sure the latest Silver run exists
            build_silver.build_month(self.spark, self.tables, "10", "R2")
            run = "R2"
        with self.assertRaises(quality.GateNotPassed):  # no checks recorded yet -> refuse
            build_gold.build(self.spark, self.tables, "FULL", "G0", {"view": 1.0, "cart": 3.0, "purchase": 5.0})
        gate = quality.run_silver_checks(self.spark, self.tables, run)
        self.assertTrue(gate["passed"], gate)
        info = build_gold.build(self.spark, self.tables, "FULL", "G1", {"view": 1.0, "cart": 3.0, "purchase": 5.0})
        self.assertEqual(info["input"]["rows"], VALID_ROWS)
        self.assertTrue(info["pivot_unpivot_consistency"]["equal"])
        ps = {r["product_id"]: r for r in self.spark.table(self.tables.gold("product_stats")).collect()}
        self.assertEqual(max(r["popularity_score"] for r in ps.values()), 1.0)
        self.assertEqual(min(r["popularity_score"] for r in ps.values()), 0.0)
        self.assertEqual(ps[1]["views"], 4)
        self.assertEqual(ps[1]["brand"], "apple")
        fb = {(r["user_id"], r["product_id"]): r["rating"]
              for r in self.spark.table(self.tables.gold("implicit_feedback")).collect()}
        self.assertEqual(fb[("101", 2)], 3.0)  # one cart
        self.assertEqual(fb[("202", 2)], 5.0)  # one purchase
        prof = {r["user_id"]: r for r in self.spark.table(self.tables.gold("user_profiles")).collect()}
        # user 101, session s1: 00:00, 00:01 x3, 00:05 -> gaps 60, 0, 0, 240 -> median 30
        self.assertEqual(prof["101"]["median_intra_session_gap_s"], 30.0)
        self.assertIsNone(prof["404"]["median_intra_session_gap_s"])
        aff = self.spark.table(self.tables.gold("user_brand_affinity")).where("user_id = '101'").collect()
        self.assertAlmostEqual(sum(r["share"] for r in aff), 1.0)
        gold_gate = quality.run_gold_checks(self.spark, self.tables, "G1")
        self.assertTrue(gold_gate["passed"], gold_gate)
        names = {r["check"] for r in gold_gate["results"]}  # P3A-C1: gate content independent of who ran it
        self.assertIn("pivot_unpivot_consistent", names)
        self.assertIn("october_only_input", names)
        self.assertEqual(len(gold_gate["results"]), 18)
        again = quality.run_gold_checks(self.spark, self.tables, "G1")
        self.assertEqual(sorted(r["check"] for r in again["results"]), sorted(names))


@unittest.skipUnless(HAS_SPARK, "pyspark not installed (runs in spark-runner)")
class QualityGateFailTests(unittest.TestCase):
    """P3-T3 acceptance: duplicate event_id + negative price => exit code != 0 and FAIL rows."""

    def test_gate_fails_closed(self) -> None:
        from adaptive_recommender.batch import build_gold, lake, quality
        from tests.spark_support import lake_spark

        spark = lake_spark()
        t = lake.LakeTables("lake", prefix="tq_")
        lake.create_bronze(spark, t)
        lake.create_silver(spark, t)
        lake.create_quality(spark, t)
        spark.sql(f"INSERT INTO {t.bronze} VALUES "
                  "('2019-10-01 00:00:00 UTC','view','1','1',NULL,NULL,'1.0','7','s','2019-Oct.csv',current_timestamp(),'B'),"
                  "('2019-10-01 00:00:00 UTC','view','1','1',NULL,NULL,'-2.0','7','s','2019-Oct.csv',current_timestamp(),'B')")
        row = ("TIMESTAMP'2019-10-01 00:00:00', 'view', 1, 1, NULL, 'cid:1', NULL, {price}, '7', 's', {o}, false, 3, "
               "DATE'2019-10-01', 0, 10, '2019-Oct.csv', 'BAD'")
        spark.sql(f"INSERT INTO {t.silver} VALUES ('dup', {row.format(price='1.0', o=1)}), "
                  f"('dup', {row.format(price='-2.0', o=2)})")
        code = quality.run_gate(spark, t, "silver", "BAD")
        self.assertNotEqual(code, 0)
        fails = {r["check"] for r in spark.table(t.checks).where("run_id = 'BAD' AND status = 'FAIL'").collect()}
        self.assertIn("unique_event_id", fails)
        self.assertIn("price_non_negative", fails)
        passes = {r["check"] for r in spark.table(t.checks).where("run_id = 'BAD' AND status = 'PASS'").collect()}
        self.assertIn("row_count_reconciliation[2019-Oct.csv]", passes)
        self.assertFalse(quality.gate_status(spark, t, "BAD", "silver")["passed"])
        with self.assertRaises(quality.GateNotPassed):
            build_gold.build(spark, t, "FULL", "GX", {"view": 1.0})

    def test_october_guard_rejects_november_rows(self) -> None:
        from adaptive_recommender.batch import build_gold
        from tests.spark_support import lake_spark

        spark = lake_spark()
        df = spark.sql("SELECT TIMESTAMP'2019-11-01 00:00:00' AS event_time, 'R' AS _silver_run_id")
        with self.assertRaises(build_gold.OctoberOnlyViolation):
            build_gold.assert_october_only(df)
        ok = spark.sql("SELECT TIMESTAMP'2019-10-31 23:59:59' AS event_time, 'R' AS _silver_run_id")
        self.assertEqual(build_gold.assert_october_only(ok)["max_event_time"], "2019-10-31 23:59:59")


if __name__ == "__main__":
    unittest.main()
