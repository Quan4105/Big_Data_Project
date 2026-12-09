"""P2-T3 profile job on two tiny local CSVs (20 rows, no HDFS). Skipped where pyspark is missing."""

import importlib.util
import tempfile
import unittest
from pathlib import Path

HAS_SPARK = importlib.util.find_spec("pyspark") is not None

HEADER = "event_time,event_type,product_id,category_id,category_code,brand,price,user_id,user_session"
OCT = [
    "2019-10-01 00:00:00 UTC,view,1,10,electronics.phone,apple,100.0,1,s1",
    "2019-10-01 00:01:00 UTC,view,1,10,electronics.phone,apple,100.0,1,s1",
    "2019-10-01 00:01:00 UTC,view,1,10,electronics.phone,apple,100.0,1,s1",  # exact duplicate of the previous row
    "2019-10-01 00:02:00 UTC,cart,2,20,,samsung,50.0,1,s1",
    "2019-10-02 10:00:00 UTC,view,3,30,,,0,2,s2",
    "2019-10-02 10:05:00 UTC,purchase,2,20,,samsung,50.0,2,s2",
    "not-a-time,view,4,10,electronics.phone,xiaomi,10.0,3,s3",  # parse failure
    "2019-10-03 00:00:00 UTC,view,4,10,electronics.phone,xiaomi,10.0,4,s3",  # s3 has two user_ids
    "2019-10-31 23:59:59 UTC,view,5,40,appliances.kettle,bosch,-1.0,5,",  # null session, negative price
    "2019-10-15 12:00:00 UTC,view,1,10,electronics.phone,apple,100.0,5,s5",
]
NOV = [
    "2019-11-01 00:00:00 UTC,view,1,10,electronics.phone,apple,100.0,1,n1",
    "2019-11-01 00:01:00 UTC,cart,1,10,electronics.phone,apple,100.0,1,n1",
    "2019-11-01 00:02:00 UTC,purchase,1,10,electronics.phone,apple,100.0,1,n1",
    "2019-11-02 00:00:00 UTC,view,6,50,,lg,20.0,6,n2",
    "2019-11-02 00:01:00 UTC,view,7,50,,lg,20.0,6,n2",
    "2019-11-03 00:00:00 UTC,view,2,20,,samsung,50.0,2,n3",
    "2019-11-04 00:00:00 UTC,view,8,60,sport.bike,,30.0,7,n4",
    "2019-11-04 00:01:00 UTC,view,8,60,sport.bike,,30.0,7,n4",
    "2019-11-05 00:00:00 UTC,remove_from_cart,8,60,sport.bike,,30.0,7,n4",
    "2019-11-06 00:00:00 UTC,view,9,70,kids.toy,lego,15.0,8,n5",
]


@unittest.skipUnless(HAS_SPARK, "pyspark not installed (runs in spark-runner)")
class ProfileDatasetSparkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        from adaptive_recommender.batch import profile_dataset as pd
        from adaptive_recommender.common.config import Settings

        cls.tmp = tempfile.TemporaryDirectory()
        root = Path(cls.tmp.name)
        paths = {}
        for month, rows in (("10", OCT), ("11", NOV)):
            p = root / f"{month}.csv"
            p.write_text(HEADER + "\n" + "\n".join(rows) + "\n", encoding="utf-8")
            paths[month] = str(p)
        settings = Settings(spark_master="local[1]", spark_driver_memory="1g", spark_shuffle_partitions=2)
        # Shared session (Iceberg jar must be on the JVM classpath for the P3 tests).
        from tests.spark_support import lake_spark

        cls.spark = lake_spark()
        for k, v in pd.JOB_CONF.items():
            cls.spark.conf.set(k, v)
        cls.result = pd.run_profile(cls.spark, paths, (root / "work").as_uri(), settings, run_id="TEST")

    @classmethod
    def tearDownClass(cls) -> None:
        cls.tmp.cleanup()  # the shared session is stopped at interpreter exit

    def test_rows_parse_failures_and_time_range(self) -> None:
        o = self.result["months"]["10"]
        self.assertEqual(o["rows"], 10)
        self.assertEqual(o["event_time"]["parse_failures"], 1)
        self.assertFalse(o["event_time"]["format_matches"])
        self.assertEqual(o["event_time"]["min"], "2019-10-01T00:00:00")
        self.assertEqual(o["event_time"]["max"], "2019-10-31T23:59:59")
        self.assertTrue(self.result["months"]["11"]["event_time"]["format_matches"])

    def test_nulls_price_duplicates_sessions(self) -> None:
        o = self.result["months"]["10"]
        self.assertEqual(o["nulls"]["category_code"]["count"], 3)
        self.assertEqual(o["nulls"]["category_code"]["ratio"], 0.3)
        self.assertEqual(o["nulls"]["brand"]["count"], 1)
        self.assertEqual(o["nulls"]["user_session"]["count"], 1)
        self.assertEqual(o["nulls"]["user_id"]["count"], 0)
        self.assertEqual(o["price"]["negative"], 1)
        self.assertEqual(o["price"]["zero"], 1)
        self.assertEqual(o["duplicates"]["duplicate_surplus_rows"], 1)
        self.assertEqual(o["duplicates"]["distinct_rows"], 9)
        self.assertEqual(self.result["months"]["11"]["duplicates"]["duplicate_surplus_rows"], 0)
        self.assertEqual(o["csv_scans"], 2)
        self.assertEqual(o["sessions"]["distinct"], 4)
        self.assertEqual(o["sessions"]["with_more_than_one_user_id"], 1)
        self.assertEqual(o["users"]["distinct"], 5)
        self.assertEqual(o["products"]["distinct"], 5)
        self.assertEqual(o["products"]["events_per_key"]["max"], 4)
        self.assertEqual(o["categories_brands"]["distinct_category_id"], 4)
        self.assertEqual(o["categories_brands"]["distinct_category_key_d05"], 4)  # phone, kettle, cid:20, cid:30

    def test_event_types_and_remove_from_cart(self) -> None:
        o, n = self.result["months"]["10"], self.result["months"]["11"]
        self.assertEqual(o["event_type_counts"], {"view": 8, "cart": 1, "purchase": 1})
        self.assertFalse(o["remove_from_cart_present"])
        self.assertTrue(n["remove_from_cart_present"])
        self.assertEqual(n["remove_from_cart_rows"], 1)

    def test_overlap(self) -> None:
        ov = self.result["overlap_oct_nov"]
        self.assertEqual((ov["users"]["oct"], ov["users"]["nov"], ov["users"]["both"]), (5, 5, 2))
        self.assertEqual(ov["users"]["share_of_nov"], 0.4)
        self.assertEqual(ov["products"]["both"], 2)
        self.assertEqual(ov["categories_id"]["both"], 2)
        self.assertEqual(ov["brands"]["both"], 2)
        self.assertEqual(ov["nov_events_from_oct_warm_users"]["events"], 4)
        self.assertEqual(ov["nov_events_from_oct_warm_users"]["share"], 0.4)

    def test_samples_are_nested(self) -> None:
        for m in ("10", "11"):
            s = self.result["months"][m]["samples_d12"]
            self.assertLessEqual(s["S1"]["users"], s["S10"]["users"])
            self.assertLessEqual(s["S10"]["users"], self.result["months"][m]["users"]["distinct"])
            self.assertLessEqual(s["S10"]["events"], self.result["months"][m]["rows"])


if __name__ == "__main__":
    unittest.main()
