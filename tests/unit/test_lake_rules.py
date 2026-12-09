"""Pure (no Spark) tests for P3 rules, docker-stats parsing and tasks.py lake guards."""

from __future__ import annotations

import hashlib
import importlib.util
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

from adaptive_recommender.common import docker_stats as ds
from adaptive_recommender.common import lake_rules as lr

ROOT = Path(__file__).resolve().parents[2]


def _load_tasks():
    spec = importlib.util.spec_from_file_location("tasks_under_test", ROOT / "scripts" / "tasks.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class LakeRulesTests(unittest.TestCase):
    def test_natural_event_id_formula(self) -> None:
        t = datetime(2019, 10, 1, 7, 0, 5, tzinfo=timezone(timedelta(hours=7)))  # = 00:00:05Z
        got = lr.natural_event_id("42", None, t, "view", 1005, 2)
        raw = "42||2019-10-01T00:00:05Z|view|1005|2"
        self.assertEqual(got, hashlib.sha256(raw.encode()).hexdigest())
        self.assertNotEqual(got, lr.natural_event_id("42", None, t, "view", 1005, 1))
        with self.assertRaises(ValueError):
            lr.natural_event_id("42", None, datetime(2019, 10, 1), "view", 1, 1)

    def test_sample_filter_and_bounds(self) -> None:
        self.assertEqual(lr.sample_filter("S10"), "sample_bucket BETWEEN 0 AND 9")
        self.assertEqual(lr.sample_filter("S1"), "sample_bucket BETWEEN 0 AND 0")
        self.assertIsNone(lr.sample_filter("FULL"))
        with self.assertRaises(ValueError):
            lr.sample_filter("S5")
        self.assertEqual(lr.month_bounds("10"), ("2019-10-01 00:00:00", "2019-11-01 00:00:00"))
        self.assertEqual(lr.month_bounds("11")[1], "2019-12-01 00:00:00")
        self.assertEqual(lr.OCTOBER_END, lr.month_bounds("10")[1])

    def test_bucket_expression_hashes_strings(self) -> None:
        self.assertEqual(lr.BUCKET_EXPR, "pmod(xxhash64(user_id), 100)")
        self.assertNotIn("bigint", lr.SILVER_BUCKET_EXPR.lower())
        self.assertIn("-1", lr.SILVER_BUCKET_EXPR)


STATS = """# docker stats sampled during silver
## 2026-11-30T10:00:00+00:00
NAME                 CPU %     MEM USAGE / LIMIT     MEM %
p3-silver-x          350.1%    4.5GiB / 9.7GiB       46.3%
codebase-namenode-1  1.0%      360MiB / 9.7GiB       3.6%
# disk free (repo drive): 50.1 GiB

## 2026-11-30T10:00:30+00:00
NAME                 CPU %     MEM USAGE / LIMIT     MEM %
p3-silver-x          390.0%    5.25GiB / 9.7GiB      54.1%
codebase-namenode-1  1.0%      300MiB / 9.7GiB       3.0%
"""


class DockerStatsTests(unittest.TestCase):
    def test_parse_and_peaks(self) -> None:
        self.assertEqual(ds.parse_bytes("360MiB"), 360 * 1024 ** 2)
        self.assertEqual(ds.parse_bytes("1.5kB"), 1500)
        samples = ds.parse_samples(STATS)
        self.assertEqual(len(samples), 2)
        p = ds.peaks(samples, "p3-silver-x")
        self.assertEqual(p["job_container_peak_gib"], 5.25)
        self.assertAlmostEqual(p["peak_gib"]["codebase-namenode-1"], round(360 / 1024, 3))
        self.assertEqual(p["max_total_at"], "2026-11-30T10:00:30+00:00")
        self.assertEqual(ds.peaks_from_file(ROOT / "does-not-exist.txt")["samples"], 0)


class TasksLakeGuardTests(unittest.TestCase):
    def test_driver_and_partition_guards(self) -> None:
        tasks = _load_tasks()
        self.assertEqual(tasks.lake_job_settings(True, {}), ("5g", 200))
        self.assertEqual(tasks.lake_job_settings(False, {}), ("4g", 64))
        with self.assertRaises(ValueError):
            tasks.lake_job_settings(True, {"SPARK_DRIVER_MEMORY": "6g"})
        with self.assertRaises(ValueError):
            tasks.lake_job_settings(True, {"SPARK_SHUFFLE_PARTITIONS": "32"})
        self.assertEqual(tasks.lake_job_settings(False, {"SPARK_SHUFFLE_PARTITIONS": "32"}), ("4g", 32))
        parser = tasks.build_parser()
        self.assertIs(parser.parse_args(["silver", "--month", "10"]).handler, tasks.t_silver)
        self.assertIs(parser.parse_args(["gold"]).handler, tasks.t_gold)
        self.assertEqual(parser.parse_args(["gold"]).sample, "S10")
        self.assertIs(parser.parse_args(["quality", "--layer", "gold", "--run-id", "x"]).handler, tasks.t_quality)


if __name__ == "__main__":
    unittest.main()
