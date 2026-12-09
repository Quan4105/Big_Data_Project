"""P7 harness: result schema, spread statistics, Spark REST aggregation (pure), plan signature, summary rendering."""

import copy
import json
import tempfile
import unittest
from pathlib import Path

from adaptive_recommender.bench import common, harness, spark_metrics, summarize


def good_doc(**over):
    reps = [{"i": i, "runtime_s": 10.0 + i, "input_bytes": 1000, "tasks": 4} for i in (1, 2, 3, 4, 5)]
    doc = {"benchmark": "B1_storage", "run_id": "s-x", "suite_run_id": "s", "git_commit": "abc123", "worktree_dirty": True, "measured": True,
           "started_at": "2026-12-01T00:00:00+00:00", "finished_at": "2026-12-01T00:01:00+00:00",
           "machine": {"host_os": "Windows 10", "cpu": "cpu", "logical_cores": 6, "ram_gb": 16.0, "docker_mem_limit_gb": 9.7},
           "versions": {"spark": "3.5.8"}, "spark_conf": {"spark.sql.iceberg.vectorization.enabled": "false"},
           "workload": {"dataset": "d", "query": "Q1"}, "factor": {"name": "format", "value": "csv"}, "warmups": [{"i": 1, "runtime_s": 12.0}],
           "repetitions": reps, "summary": harness.runtime_summary(reps), "units": harness.UNITS, "notes": "n", "raw_paths": [],
           "host_resources": {"host_free_memory_mb": {"before": 3000, "min_sampled": 1500, "after": 2500}}}
    doc.update(over)
    return doc


class SchemaTests(unittest.TestCase):
    def test_valid_document_passes(self):
        self.assertEqual(harness.validate_result(good_doc()), [])

    def test_each_rule_is_enforced(self):
        d = good_doc(); d["repetitions"] = d["repetitions"][:2]
        self.assertTrue(any("repetitions" in e for e in harness.validate_result(d)))
        d = good_doc(warmups=[]); self.assertIn("no warm-up recorded", harness.validate_result(d))
        d = good_doc(measured=False); self.assertIn("measured must be true", harness.validate_result(d))
        d = good_doc(); d["spark_conf"] = {}; self.assertTrue(any("vectorization" in e for e in harness.validate_result(d)))
        d = good_doc(); d["machine"]["docker_mem_limit_gb"] = None; self.assertTrue(any("docker_mem_limit_gb" in e for e in harness.validate_result(d)))
        d = good_doc(); d["host_resources"] = {"host_free_memory_mb": None}; self.assertTrue(any("host_free_memory_mb" in e for e in harness.validate_result(d)))
        d = good_doc(); del d["worktree_dirty"]; self.assertTrue(any("git_commit" in e for e in harness.validate_result(d)))
        d = good_doc(); del d["units"]; self.assertEqual(harness.validate_result(d), ["missing key: units"])

    def test_streaming_warmup_object_counts(self):
        d = good_doc(); del d["warmups"]; d["warmup"] = {"seconds": 30}
        self.assertEqual(harness.validate_result(d), [])

    def test_spread_and_summary_ignore_failed_repetitions(self):
        s = harness.spread([1.0, 2.0, 3.0, 4.0, 10.0])
        self.assertEqual((s["median"], s["min"], s["max"], s["n"]), (3.0, 1.0, 10.0, 5))
        reps = [{"runtime_s": 1.0}, {"runtime_s": 3.0}, {"runtime_s": 99.0, "error": "OOM"}]
        sm = harness.runtime_summary(reps)
        self.assertEqual((sm["runtime_s_median"], sm["ok_repetitions"], sm["failed_repetitions"]), (2.0, 2, 1))

    def test_attach_host_resources_writes_through_code(self):
        with tempfile.TemporaryDirectory() as t:
            p = Path(t) / "r.json"
            d = good_doc(); d["host_resources"] = {"host_free_memory_mb": None}
            p.write_text(json.dumps(d), encoding="utf-8")
            harness.attach_host_resources(p, {"host_free_memory_mb": {"before": 1, "min_sampled": 0, "after": 1}, "docker_stats": {}, "path": "x"})
            self.assertEqual(harness.validate_result(json.loads(p.read_text(encoding="utf-8"))), [])

    def test_result_path_per_benchmark(self):
        self.assertEqual(harness.result_path("B5_streaming", "r").as_posix(), "evidence/benchmarks/b5/r.json")


class SparkMetricsTests(unittest.TestCase):
    def test_aggregate_group_sums_only_this_group_and_completed_stages(self):
        jobs = [{"jobId": 1, "jobGroup": "g1", "stageIds": [10, 11]}, {"jobId": 2, "jobGroup": "other", "stageIds": [12]}]
        stages = [{"stageId": 10, "attemptId": 0, "status": "COMPLETE", "inputBytes": 100, "shuffleWriteBytes": 7, "numTasks": 4, "diskBytesSpilled": 5},
                  {"stageId": 11, "attemptId": 0, "status": "COMPLETE", "shuffleReadBytes": 7, "numTasks": 2},
                  {"stageId": 12, "attemptId": 0, "status": "COMPLETE", "inputBytes": 999, "numTasks": 9},
                  {"stageId": 13, "attemptId": 0, "status": "SKIPPED", "inputBytes": 1}]
        summ = {(10, 0): {"executorRunTime": [1000, 4000]}, (11, 0): {"executorRunTime": [500, 900]}}
        sql = [{"successJobIds": [1], "nodes": [{"nodeName": "BatchScan lake.silver.events", "metrics": [
            {"name": "resultDataFiles", "value": "12"}, {"name": "skippedDataFiles", "value": "1,200"}, {"name": "scan time", "value": "total (min, med, max)\n5 s (1 s, 2 s, 3 s)"}]},
            {"nodeName": "HashAggregate", "metrics": [{"name": "x", "value": "1"}]}]},
               {"successJobIds": [2], "nodes": [{"nodeName": "Scan parquet", "metrics": [{"name": "number of files read", "value": "77"}]}]}]
        out = spark_metrics.aggregate_group(jobs, stages, summ, sql, "g1")
        self.assertEqual((out["jobs"], out["stages"], out["tasks"], out["input_bytes"]), (1, 2, 6, 100))
        self.assertEqual((out["shuffle_write_bytes"], out["shuffle_read_bytes"], out["spill_bytes"]), (7, 7, 5))
        self.assertEqual((out["max_task_s"], out["median_task_s"]), (4.0, 1.0))
        self.assertEqual(out["scan_metrics"], {"resultDataFiles": 12, "skippedDataFiles": 1200})

    def test_num_parses_plain_numbers_only(self):
        self.assertEqual(spark_metrics._num("1,234"), 1234.0)
        self.assertIsNone(spark_metrics._num("total (min, med, max)\n1 (1, 1, 1)"))


class CommonTests(unittest.TestCase):
    def test_plan_signature_finds_strategy_and_ignores_ids(self):
        a = "AdaptiveSparkPlan isFinalPlan=true\n+- BroadcastHashJoin [product_id#12L], [product_id#40L]\n   +- Scan hdfs://x/1"
        b = a.replace("#12L", "#99L").replace("#40L", "#7L")
        sa, sb = common.plan_signature(a), common.plan_signature(b)
        self.assertEqual(sa["join_strategies"], ["BroadcastHashJoin"])
        self.assertEqual(sa["plan_hash"], sb["plan_hash"])
        self.assertTrue(sa["adaptive"])
        self.assertEqual(common.plan_signature("SortMergeJoin [a], [b]")["join_strategies"], ["SortMergeJoin"])


class SummaryTests(unittest.TestCase):
    def test_summary_is_generated_from_valid_files_and_flags_invalid_ones(self):
        with tempfile.TemporaryDirectory() as t:
            root = Path(t)
            (root / "b1").mkdir()
            ok = good_doc(); bad = good_doc(run_id="s-bad", measured=False); bad["factor"]["value"] = "parquet"
            (root / "b1" / "s-x.json").write_text(json.dumps(ok), encoding="utf-8")
            (root / "b1" / "s-bad.json").write_text(json.dumps(bad), encoding="utf-8")
            text = summarize.render(root)
            self.assertIn("## B1 Storage format and pruning", text)
            self.assertIn("| Q1 | csv | 13.00 | 11.00-15.00 |", text)
            self.assertIn("INVALID: measured must be true", text)
            self.assertNotIn("| parquet |", text)  # an invalid file never feeds a table
            self.assertIn("B4 Skew and AQE: CUT (D-18)", text)
            self.assertIn("B6 Scaling: CUT (D-18)", text)

    def test_newer_run_of_the_same_variant_supersedes_the_older(self):
        with tempfile.TemporaryDirectory() as t:
            root = Path(t); (root / "b1").mkdir()
            old = good_doc(); new = copy.deepcopy(old); new["run_id"] = "s2-x"; new["started_at"] = "2026-12-02T00:00:00+00:00"
            new["repetitions"] = [dict(r, runtime_s=r["runtime_s"] + 100) for r in new["repetitions"]]; new["summary"] = harness.runtime_summary(new["repetitions"])
            for d in (old, new):
                (root / "b1" / f"{d['run_id']}.json").write_text(json.dumps(d), encoding="utf-8")
            text = summarize.render(root)
            self.assertIn("113.00", text)
            self.assertNotIn("| Q1 | csv | 13.00 |", text)


if __name__ == "__main__":
    unittest.main()
