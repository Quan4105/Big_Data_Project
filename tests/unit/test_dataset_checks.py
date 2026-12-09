"""P2 pure logic: raw checksums, HDFS put report parsing, overlap/sample helpers, dataset.md rendering."""

import hashlib
import importlib.util
import json
import sys
import tempfile
import unittest
from pathlib import Path

from adaptive_recommender.common import dataset_checks as dc
from adaptive_recommender.common import dataset_report as dr

ROOT = Path(__file__).resolve().parents[2]


def _load_script(name: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / "scripts" / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


checksum_raw = _load_script("checksum_raw")
render_dataset_md = _load_script("render_dataset_md")


class ChecksumRawTests(unittest.TestCase):
    def test_sha256_header_and_size(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "2019-Oct.csv"
            body = (checksum_raw.EXPECTED_HEADER + "\n" + "x\n" * 1000).encode()
            path.write_bytes(body)
            info = checksum_raw.describe_file(path)
            self.assertEqual(info["sha256"], hashlib.sha256(body).hexdigest())
            self.assertEqual(checksum_raw.sha256_file(path, chunk=7), info["sha256"], "chunk size must not matter")
            self.assertEqual(info["bytes"], len(body))
            self.assertTrue(info["header_ok"])
            self.assertEqual(info["header_columns"], 9)

    def test_crlf_header_ok_and_wrong_header_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            good = Path(tmp) / "a.csv"
            good.write_bytes((checksum_raw.EXPECTED_HEADER + "\r\n1\r\n").encode())
            self.assertTrue(checksum_raw.describe_file(good)["header_ok"])
            bad = Path(tmp) / "b.csv"
            bad.write_bytes(b"event_time,event_type\n")
            self.assertFalse(checksum_raw.describe_file(bad)["header_ok"])

    def test_main_reports_missing_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "raw.json"
            code = checksum_raw.main(["--raw-dir", tmp, "--output", str(out)])
            self.assertEqual(code, 1)
            self.assertEqual(len(json.loads(out.read_text())["problems"]), 2)


HDFS_LOG = """PUT 2019-Oct.csv (300 bytes) start 2026-11-30T00:00:00Z
== hdfs dfs -stat (bytes replication blocksize name)
300 1 134217728 2019-Oct.csv
200 1 134217728 2019-Nov.csv
== hdfs fsck /raw/rees46 -files -blocks
/raw/rees46/2019-Nov.csv 200 bytes, replicated: replication=1, 1 block(s):  OK
0. BP-1:blk_1_1 len=200 Live_repl=1

/raw/rees46/2019-Oct.csv 300 bytes, replicated: replication=1, 2 block(s):  OK
0. BP-1:blk_2_1 len=150 Live_repl=1
1. BP-1:blk_3_1 len=150 Live_repl=1

The filesystem under path '/raw/rees46' is HEALTHY
HDFS_SHA256 {a} 2019-Oct.csv
HDFS_SHA256 {b} 2019-Nov.csv
""".format(a="a" * 64, b="b" * 64)


class HdfsPutParsingTests(unittest.TestCase):
    def test_parse_and_compare(self) -> None:
        parsed = dc.parse_hdfs_put_output(HDFS_LOG)
        self.assertTrue(parsed["fsck_healthy"])
        self.assertEqual(parsed["fsck"]["2019-Oct.csv"]["blocks"], 2)
        self.assertEqual(parsed["fsck"]["2019-Oct.csv"]["live_repl"], [1, 1])
        raw = [{"name": "2019-Oct.csv", "bytes": 300, "sha256": "a" * 64},
               {"name": "2019-Nov.csv", "bytes": 200, "sha256": "c" * 64}]
        rows = {r["name"]: r for r in dc.compare_checksums(raw, parsed, replication=1)}
        self.assertTrue(rows["2019-Oct.csv"]["sha256_match"])
        self.assertTrue(rows["2019-Oct.csv"]["all_blocks_live"])
        self.assertFalse(rows["2019-Nov.csv"]["sha256_match"], "a different HDFS hash must fail")

    def test_missing_hash_and_unhealthy(self) -> None:
        parsed = dc.parse_hdfs_put_output(HDFS_LOG.replace("HEALTHY", "CORRUPT").split("HDFS_SHA256")[0])
        self.assertFalse(parsed["fsck_healthy"])
        rows = dc.compare_checksums([{"name": "2019-Oct.csv", "bytes": 300, "sha256": "a" * 64}], parsed)
        self.assertIsNone(rows[0]["hdfs_sha256"])
        self.assertFalse(rows[0]["sha256_match"])


class OverlapAndSampleTests(unittest.TestCase):
    def test_ratio(self) -> None:
        self.assertEqual(dc.ratio(1, 3, 4), 0.3333)
        self.assertIsNone(dc.ratio(1, 0))
        self.assertIsNone(dc.ratio(None, 5))

    def test_overlap(self) -> None:
        o = dc.overlap(10, 20, 5)
        self.assertEqual(o["union"], 25)
        self.assertEqual(o["share_of_oct"], 0.5)
        self.assertEqual(o["share_of_nov"], 0.25)
        self.assertEqual(o["jaccard"], 0.2)

    def test_sample_sizes(self) -> None:
        rows = [{"bucket": 0, "users": 2, "events": 10}, {"bucket": 3, "users": 1, "events": 4},
                {"bucket": 9, "users": 5, "events": 1}]
        s = dc.sample_sizes(rows, {"S1": range(0, 1), "S10": range(0, 10)})
        self.assertEqual(s["S1"], {"users": 2, "events": 10})
        self.assertEqual(s["S10"], {"users": 8, "events": 15})


def _month(rows: int, rfc: int = 0) -> dict:
    counts = {"view": rows - 3 - rfc, "cart": 2, "purchase": 1}
    if rfc:
        counts["remove_from_cart"] = rfc
    cols = ("event_time", "event_type", "product_id", "category_id", "category_code", "brand", "price", "user_id",
            "user_session")
    return {
        "rows": rows,
        "event_time": {"format": "yyyy-MM-dd HH:mm:ss z", "parse_failures": 0, "not_utc_suffix": 0,
                       "format_matches": True, "min": "2019-10-01T00:00:00", "max": "2019-10-31T23:59:59"},
        "event_type_counts": counts,
        "event_type_ratios": {k: v / rows for k, v in counts.items()},
        "unknown_event_types": [],
        "remove_from_cart_present": rfc > 0,
        "remove_from_cart_rows": rfc,
        "nulls": {c: {"count": 3 if c == "category_code" else 0, "ratio": 3 / rows if c == "category_code" else 0.0}
                  for c in cols},
        "price": {"unparseable": 0, "negative": 0, "zero": 1, "zero_ratio": 1 / rows, "min": 0.0, "max": 9.5},
        "id_shape": {"user_id_non_numeric": 0, "product_id_non_numeric": 0, "category_id_non_numeric": 0},
        "users": {"distinct": 4, "events_per_key": {"p50": 2.0, "p90": 3.0, "p99": 3.0, "max": 3}},
        "products": {"distinct": 5, "events_per_key": {"p50": 1.0, "p90": 2.0, "p99": 2.0, "max": 2},
                     "top10_share": 1.0},
        "categories_brands": {"distinct_category_id": 3, "distinct_category_code": 2, "distinct_category_key_d05": 3,
                              "distinct_brand": 2, "category_id_with_multiple_codes": 0},
        "sessions": {"distinct": 5, "with_more_than_one_user_id": 1, "method": "exact (groupBy user_session)"},
        "duplicates": {"distinct_rows": rows - 1, "duplicate_groups": 1, "duplicate_surplus_rows": 1,
                       "max_copies_of_one_row": 2},
        "samples_d12": {"rule": "r", "S1": {"users": 1, "events": 2, "event_share": 0.2},
                        "S10": {"users": 2, "events": 4, "event_share": 0.4}},
        "runtime_seconds": {"groups": {"basic": 1.0}, "total": 1.0},
    }


SMALL_PROFILE = {
    "run_id": "TEST", "input_paths": {"10": "a.csv", "11": "b.csv"}, "spark_version": "3.5.8",
    "runtime_seconds_total": 2.0, "spark_conf": {"spark.master": "local[1]"},
    "provenance": {"git_head": "x", "worktree_dirty": True, "worktree_diff_sha256": "y", "untracked_count": 1},
    "months": {"10": _month(10), "11": _month(20)},
    "overlap_oct_nov": {
        "users": dc.overlap(4, 4, 2), "products": dc.overlap(5, 5, 5), "categories_id": dc.overlap(3, 3, 3),
        "categories_code": dc.overlap(2, 2, 2), "brands": dc.overlap(2, 2, 1),
        "nov_events_from_oct_warm_users": {"events": 12, "nov_rows": 20, "share": 0.6, "definition": "d"},
    },
}


class TasksProfileGuardTests(unittest.TestCase):
    def test_memory_gb_and_registered_targets(self) -> None:
        tasks = _load_script("tasks")
        self.assertEqual(tasks.memory_gb("4g"), 4.0)
        self.assertEqual(tasks.memory_gb("512m"), 0.5)
        self.assertGreater(tasks.memory_gb("6g"), tasks.PROFILE_DRIVER_MEMORY_MAX_GB)
        parser = tasks.build_parser()
        for target in ("hdfs-put-raw", "profile", "lake-check"):
            args = parser.parse_args([target])
            stub = "task" in getattr(args.handler, "__code__", compile("", "", "exec")).co_freevars
            self.assertFalse(stub, f"{target} must not be a planned stub")
        # P3 replaced the bronze stub; a still-planned target (P6) keeps the stub behaviour.
        self.assertIs(parser.parse_args(["bronze"]).handler, tasks.t_bronze)
        self.assertIn("task", parser.parse_args(["evaluate"]).handler.__code__.co_freevars)


class RenderTests(unittest.TestCase):
    def test_summary_contains_numbers_from_json(self) -> None:
        md = dr.profile_summary_markdown(SMALL_PROFILE)
        self.assertIn("`remove_from_cart`", md)
        self.assertIn("| `remove_from_cart` | 0 (0.000%) | 0 (0.000%) |", md)
        self.assertIn("**60.00%**", md)
        self.assertIn("| Rows | 10 | 20 |", md)

    def test_render_dataset_md(self) -> None:
        raw = {"files": [{"name": "2019-Oct.csv", "bytes": 5, "sha256": "f" * 64, "mtime_utc": "t",
                          "header_ok": True}], "generated_at_utc": "g"}
        hdfs = {"rows": [{"name": "2019-Oct.csv", "hdfs_bytes": 5, "replication": 1, "blocks": 1,
                          "sha256_match": True}], "ok": True, "generated_at_utc": "h"}
        text = render_dataset_md.render(SMALL_PROFILE, raw, hdfs, "evidence/dataset/profile-TEST.json")
        self.assertIn("generated from `evidence/dataset/profile-TEST.json`", text)
        self.assertIn("f" * 64, text)
        self.assertIn("## Implications", text)
        self.assertIn("30.00%", text)  # category_code null ratio of October (3/10) -> D-05 implication
        self.assertIn("remove_from_cart", text)

    def test_render_with_remove_from_cart_present(self) -> None:
        prof = json.loads(json.dumps(SMALL_PROFILE))
        prof["months"]["11"] = _month(20, rfc=2)
        text = render_dataset_md.render(prof, {"files": []}, None, "p.json")
        self.assertIn("present", text)


if __name__ == "__main__":
    unittest.main()
