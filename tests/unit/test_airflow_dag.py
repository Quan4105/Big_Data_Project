"""P11-T2: the Airflow DAG is a thin orchestrator with the planned task order (the real import check runs inside the Airflow container)."""

import ast
import importlib.util
import re
import time
import unittest
from pathlib import Path

REAL_SLEEP = time.sleep  # captured before any test patches time.sleep
DAGS = Path(__file__).resolve().parents[2] / "deploy" / "airflow" / "dags"


def load_spec():
    spec = importlib.util.spec_from_file_location("daily_batch_spec", DAGS / "daily_batch_spec.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class DagSpecTests(unittest.TestCase):
    def setUp(self):
        self.spec = load_spec()
        self.tasks = {t[0]: t for t in self.spec.TASKS}

    def test_task_order_is_the_planned_pipeline(self):
        self.assertEqual([t[0] for t in self.spec.TASKS],
                         ["mount_check", "sensor_raw_input", "bronze", "quality_bronze", "silver", "quality_silver", "gold", "quality_gold",
                          "train_als", "quality_als", "publish"])
        self.assertEqual(self.tasks["sensor_raw_input"][1], "sensor")

    def test_every_pipeline_task_calls_a_repo_module_in_the_runner(self):
        for tid, kind, cmd in self.spec.TASKS:
            if tid in ("mount_check", "sensor_raw_input"):
                continue
            self.assertIn("spark-runner python -m adaptive_recommender.batch.", cmd, tid)
            self.assertIn('--project-directory "$HOST_PROJECT_DIR"', cmd, tid)  # host paths for the bind mounts (docker socket of the host)

    def test_logic_flags_live_in_the_modules_not_the_dag(self):
        self.assertIn("--skip-if-loaded", self.tasks["bronze"][2])
        self.assertIn("--skip-if-current", self.tasks["silver"][2])
        self.assertIn("--layer bronze", self.tasks["quality_bronze"][2])
        self.assertIn("--layer silver --run-id current", self.tasks["quality_silver"][2])
        self.assertNotRegex(" ".join(t[2] for t in self.spec.TASKS), r"\bif \[|\bcase\b")  # no branching shell in the DAG commands

    def test_demo_is_s10_and_never_touches_the_serving_keyspace(self):
        self.assertIn("--sample S10", self.tasks["gold"][2])
        for tid, _, cmd in self.spec.TASKS:
            self.assertNotIn("FULL", cmd, tid)
            self.assertIsNone(re.search(r"CASSANDRA_KEYSPACE=ecommerce(\s|$)", cmd), tid)
            self.assertNotIn("--truncate", cmd, tid)
        publish = self.tasks["publish"][2]
        self.assertIn(f"CASSANDRA_KEYSPACE={self.spec.SCRATCH_KEYSPACE}", publish)
        self.assertNotEqual(self.spec.SCRATCH_KEYSPACE, "ecommerce")
        self.assertNotEqual(self.spec.SCRATCH_KEYSPACE, "ecommerce_fixture")
        self.assertIn("--create-schema", publish)

    def test_als_is_built_from_the_new_gold_run_and_gated(self):
        self.assertIn(f"--gold-run-id {self.spec.GOLD_ID}", self.tasks["train_als"][2])
        self.assertIn(f"--run-id {self.spec.ALS_ID}", self.tasks["train_als"][2])
        self.assertIn(f"--run-id {self.spec.ALS_ID}", self.tasks["quality_als"][2])
        self.assertIn(f"--als-run-id {self.spec.ALS_ID}", self.tasks["publish"][2])
        self.assertNotEqual(self.spec.GOLD_ID, self.spec.ALS_ID)

    def test_dag_file_parses_and_is_paused_without_catchup(self):
        tree = ast.parse((DAGS / "daily_batch.py").read_text(encoding="utf-8"))
        text = (DAGS / "daily_batch.py").read_text(encoding="utf-8")
        self.assertIn("catchup=False", text)
        self.assertIn("is_paused_upon_creation=True", text)
        self.assertIn('"retries": 1', text)
        self.assertTrue(any(isinstance(n, ast.With) for n in ast.walk(tree)))

    def test_compose_airflow_service_is_a_profile_and_pinned(self):
        compose = (Path(__file__).resolve().parents[2] / "docker-compose.yml").read_text(encoding="utf-8")
        block = compose[compose.index("  airflow:\n"):]
        self.assertIn('profiles: ["airflow"]', block.split("\nvolumes:")[0])
        self.assertIn("adaptive-rec/airflow:2.9.3", block)
        docker = (Path(__file__).resolve().parents[2] / "deploy" / "airflow" / "Dockerfile").read_text(encoding="utf-8")
        self.assertIn("apache/airflow:2.9.3", docker)


class ModuleRuleTests(unittest.TestCase):
    def test_silver_is_current_rule(self):
        from adaptive_recommender.batch.build_silver import silver_is_current

        ok = dict(bronze_rows=100, silver_rows=90, invalid_rows=10, run_ids=["r1"], gate_passed=True)
        self.assertTrue(silver_is_current(**ok))
        for change in ({"gate_passed": False}, {"run_ids": []}, {"run_ids": ["a", "b"]}, {"invalid_rows": 9}, {"bronze_rows": 0, "silver_rows": 0, "invalid_rows": 0}):
            self.assertFalse(silver_is_current(**{**ok, **change}), change)

    def test_init_tables_are_retargeted_to_the_scratch_keyspace(self):
        from adaptive_recommender.batch.publish_serving import init_tables_cql

        init = (Path(__file__).resolve().parents[2] / "deploy" / "cassandra" / "init.cql").read_text(encoding="utf-8")
        stmts = init_tables_cql(init, "ecommerce_airflow_demo")
        self.assertTrue(stmts)
        self.assertTrue(all(s.startswith("CREATE TABLE IF NOT EXISTS ecommerce_airflow_demo.") for s in stmts))
        joined = " ".join(stmts)
        self.assertIn("recommendation_candidates", joined)
        self.assertIn("product_stats", joined)
        self.assertNotIn("ecommerce_fixture", joined)  # only the lake keyspace's tables are copied


TRIGGER_OUTPUT = (
    "Loaded API auth backend: airflow.api.auth.backend.session\n"
    '[{"conf": {}, "dag_id": "daily_batch", "dag_run_id": "manual__2026-12-02T02:51:45+00:00", "state": "queued"}]\n'
)


class AirflowDemoScriptTests(unittest.TestCase):
    """P11-T2 defects 2 and 3: the trigger output has a log line before the JSON; the memory guard must live for the whole run."""

    def setUp(self):
        import sys
        import tempfile
        from subprocess import CompletedProcess
        from unittest import mock

        sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
        import airflow_demo

        self.m = airflow_demo
        self.CP = CompletedProcess
        self.tmp = tempfile.TemporaryDirectory()
        self.mock = mock
        self.calls = []

    def tearDown(self):
        self.tmp.cleanup()

    def fake_af(self, trigger_stdout, states=("queued", "running", "running", "success")):
        seq = iter(states)
        last = {"s": "queued"}

        def af(*args, **kw):
            self.calls.append(args)
            if args[:2] == ("dags", "trigger"):
                return self.CP(args, 0, trigger_stdout, "")
            if args[:2] == ("dags", "list-runs"):
                last["s"] = next(seq, last["s"])
                return self.CP(args, 0, "Loaded API auth backend: x\n" + '[{"run_id": "manual__2026-12-02T02:51:45+00:00", "state": "%s", "start_date": "2026-12-02T02:51:45+00:00"}]' % last["s"], "")
            if args[:2] == ("tasks", "states-for-dag-run"):
                return self.CP(args, 0, '[{"task_id": "gold", "state": "success", "start_date": "2026-12-02T03:00:00+00:00", "end_date": "2026-12-02T03:08:00+00:00"}]', "")
            return self.CP(args, 0, "", "")

        return af

    def run_script(self, trigger_stdout, mem_values=None):
        m = self.m
        mem_iter = iter(mem_values or [])
        patches = [self.mock.patch.object(m, "af", self.fake_af(trigger_stdout)), self.mock.patch.object(m, "EVIDENCE", Path(self.tmp.name)),
                   self.mock.patch.object(m, "MEM_INTERVAL_S", 0.01),
                   self.mock.patch.object(m.T, "host_free_memory_mb", lambda: next(mem_iter, 5000)),
                   self.mock.patch.object(m.time, "sleep", lambda s: REAL_SLEEP(0.05)),
                   self.mock.patch.object(m.subprocess, "run", lambda *a, **k: self.CP(a, 0, "", ""))]
        for p in patches:
            p.start()
        try:
            return m.run(None)
        finally:
            for p in patches:
                p.stop()

    def test_trigger_output_with_a_leading_log_line_is_parsed(self):
        parsed = self.m.parse_json_output(TRIGGER_OUTPUT)
        self.assertEqual(parsed[0]["dag_run_id"], "manual__2026-12-02T02:51:45+00:00")
        self.assertIsNone(self.m.parse_json_output("no json here\nLoaded API auth backend\n"))
        self.assertEqual(self.m.parse_json_output('log\n{\n  "a": 1\n}\n'), {"a": 1})

    def test_run_follows_the_run_and_records_it(self):
        self.assertEqual(self.run_script(TRIGGER_OUTPUT), 0)
        out = next(Path(self.tmp.name).glob("run-*"))
        self.assertIn("**success**", (out / "timings.md").read_text(encoding="utf-8"))
        self.assertIn(("dags", "pause", "daily_batch"), self.calls)  # left paused

    def test_unparseable_trigger_output_does_not_end_the_run_or_the_guard(self):
        """The old bug: 'could not trigger the DAG' -> exit while the DAG kept running unguarded. Now: fall back to the newest run, keep guarding."""
        self.assertEqual(self.run_script("totally unparseable"), 0)
        import json

        summary = json.loads(next(Path(self.tmp.name).glob("run-*")).joinpath("summary.json").read_text(encoding="utf-8"))
        self.assertEqual(summary["state"], "success")
        self.assertGreaterEqual(len(summary["host_free_memory_mb"]["samples"]), 4)  # sampled during the whole follow loop

    def test_the_guard_stops_the_run_when_memory_is_low(self):
        code = self.run_script(TRIGGER_OUTPUT, mem_values=[5000, 800])  # before = 5000, first sample 800 MB
        self.assertEqual(code, 3)
        self.assertIn(("dags", "pause", "daily_batch"), self.calls)

    def test_compose_removes_stale_airflow_pid_files_at_start(self):
        compose = (Path(__file__).resolve().parents[2] / "docker-compose.yml").read_text(encoding="utf-8")
        block = compose[compose.index("  airflow:\n"):]
        self.assertLess(block.index("rm -f /opt/airflow/*.pid"), block.index("exec airflow standalone"))


if __name__ == "__main__":
    unittest.main()
