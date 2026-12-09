#!/usr/bin/env python3
"""Render docs/dataset.md from the P2 evidence JSON (Plan 2 P2-T4). Standard library only.

    python scripts/render_dataset_md.py --profile evidence/dataset/profile-<run_id>.json

Every number in the generated file comes from ``--profile`` (profile JSON),
``evidence/dataset/raw-files.json`` (checksums) and ``evidence/dataset/hdfs-raw.json``
(HDFS copy). Do not edit the generated tables by hand; re-run this script instead.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Mapping

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

from adaptive_recommender.common import dataset_report as dr  # noqa: E402

RAW_JSON = ROOT / "evidence" / "dataset" / "raw-files.json"
HDFS_JSON = ROOT / "evidence" / "dataset" / "hdfs-raw.json"
OUTPUT = ROOT / "docs" / "dataset.md"
fmt, pct, table = dr.fmt, dr.pct, dr.table


def _checksum_table(raw: Mapping[str, Any], hdfs: Mapping[str, Any] | None) -> str:
    by_name = {r["name"]: r for r in (hdfs or {}).get("rows", [])}
    rows = []
    for f in raw.get("files", []):
        h = by_name.get(f["name"], {})
        rows.append([f"`{f['name']}`", fmt(f["bytes"]), f"`{f['sha256']}`", f["mtime_utc"], fmt(f["header_ok"]),
                     fmt(h.get("blocks")), fmt(h.get("replication")),
                     ("match" if h.get("sha256_match") else "MISMATCH") if h else "not run"])
    return table(["File", "Bytes", "SHA-256 (local)", "mtime (UTC)", "Header as expected", "HDFS blocks",
                  "HDFS replication", "SHA-256 re-read from HDFS"], rows)


def implications(p: Mapping[str, Any]) -> list[str]:
    m = p["months"]
    o, n = m.get("10"), m.get("11")
    both = [x for x in (o, n) if x]
    out = []

    def per_month(f) -> str:  # "October / November" pairs, see the note above the list
        return " / ".join(f(x) for x in both)

    out.append(
        "**Null categories → D-05.** `category_code` is null in "
        + per_month(lambda x: pct(x["nulls"]["category_code"]["ratio"]))
        + " of rows (`category_id` null: " + per_month(lambda x: fmt(x["nulls"]["category_id"]["count"])) + "). "
        "Dropping them would discard that share of the signal, so streaming, serving and evaluation use "
        "`category_key = coalesce(category_code, 'cid:' || category_id)`: "
        + per_month(lambda x: fmt(x["categories_brands"]["distinct_category_key_d05"]))
        + " distinct keys versus " + per_month(lambda x: fmt(x["categories_brands"]["distinct_category_code"]))
        + " distinct `category_code` values. `brand` is null in "
        + per_month(lambda x: pct(x["nulls"]["brand"]["ratio"])) + " of rows (brand affinity has no signal there).")

    rfc = [x["remove_from_cart_rows"] for x in both]
    if not any(rfc):
        out.append("**`remove_from_cart` is absent** in both months (0 rows). Replay and offline evaluation never "
                   "see it; only the live demo (`POST /events` from the browser) exercises the remove path, and its "
                   "session weight cannot be evaluated offline.")
    else:
        out.append("**`remove_from_cart` is present** (" + per_month(lambda x: fmt(x["remove_from_cart_rows"]))
                   + " rows) and is covered by replay and offline evaluation.")

    out.append(
        "**Sparsity.** `purchase` is " + per_month(lambda x: pct(x["event_type_ratios"].get("purchase"), 3))
        + " and `cart` " + per_month(lambda x: pct(x["event_type_ratios"].get("cart"), 3))
        + " of events; the median user has " + per_month(lambda x: fmt(x["users"]["events_per_key"]["p50"]))
        + " events (p99 " + per_month(lambda x: fmt(x["users"]["events_per_key"]["p99"]))
        + ") and the median product " + per_month(lambda x: fmt(x["products"]["events_per_key"]["p50"]))
        + "; the top-10 products take " + per_month(lambda x: pct(x["products"].get("top10_share")))
        + " of events. Implicit feedback (views/carts weighted) is needed for ALS; purchases alone are too sparse.")

    ov = p.get("overlap_oct_nov")
    if ov:
        u, w = ov["users"], ov["nov_events_from_oct_warm_users"]
        out.append(
            f"**Cold start → K8.** {pct(u['share_of_nov'])} of November users ({fmt(u['both'])} of "
            f"{fmt(u['nov'])}) also occur in October; they produce {pct(w['share'])} of November events. "
            f"{pct(ov['products']['share_of_nov'])} of November products occur in October. The evaluation (§6, D-13) "
            "scores October-warm users; cold users get popularity/session routes and are reported separately.")

    s = [(k, x["samples_d12"]) for k, x in sorted(m.items())]
    out.append(
        "**Sample sizes (D-12).** "
        + "; ".join(f"{dr.MONTH_LABEL.get(k, k)}: S1 = {fmt(v['S1']['users'])} users / {fmt(v['S1']['events'])} "
                    f"events, S10 = {fmt(v['S10']['users'])} users / {fmt(v['S10']['events'])} events"
                    for k, v in s) + ".")

    out.append(
        "**Identity and duplicates.** `user_session` is null in "
        + per_month(lambda x: fmt(x["nulls"]["user_session"]["count"])) + " rows and `user_id` in "
        + per_month(lambda x: fmt(x["nulls"]["user_id"]["count"])) + "; "
        + per_month(lambda x: fmt(x["sessions"]["with_more_than_one_user_id"]))
        + " sessions carry more than one `user_id`. Exact-duplicate surplus rows: "
        + per_month(lambda x: fmt(x["duplicates"]["duplicate_surplus_rows"]))
        + " — Silver keeps them with a distinct `dup_ordinal` (D-07) and counts them.")

    out.append(
        "**Timestamps.** `event_time` parse failures with `yyyy-MM-dd HH:mm:ss z`: "
        + per_month(lambda x: fmt(x["event_time"]["parse_failures"])) + "; values without the ` UTC` suffix: "
        + per_month(lambda x: fmt(x["event_time"]["not_utc_suffix"])) + ". Non-numeric `user_id`: "
        + per_month(lambda x: fmt(x["id_shape"]["user_id_non_numeric"])) + ", `product_id`: "
        + per_month(lambda x: fmt(x["id_shape"]["product_id_non_numeric"])) + ".")
    return out


def render(profile: Mapping[str, Any], raw: Mapping[str, Any], hdfs: Mapping[str, Any] | None,
           profile_path: str) -> str:
    prov = profile.get("provenance", {})
    conf = profile.get("spark_conf", {})
    conf_keys = ("spark.master", "spark.driver.memory", "spark.sql.shuffle.partitions", "spark.sql.adaptive.enabled",
                 "spark.sql.session.timeZone", "spark.sql.legacy.timeParserPolicy")
    parts = [
        "# REES46 Dataset: Acquisition and Profile",
        "<!-- GENERATED FILE: edit scripts/render_dataset_md.py, then re-run it. -->",
        f"> Tables and numbers below are generated from `{profile_path}` (run `{profile['run_id']}`), "
        "`evidence/dataset/raw-files.json` and `evidence/dataset/hdfs-raw.json` by `scripts/render_dataset_md.py`. "
        "No number in this file is typed by hand.",
        "## Source",
        "- Dataset: *eCommerce behavior data from multi category store* (REES46 Open CDP), files `2019-Oct.csv` and "
        "`2019-Nov.csv` only.\n"
        "- Source pages: [Kaggle dataset (mkechinov)](https://www.kaggle.com/datasets/mkechinov/"
        "ecommerce-behavior-data-from-multi-category-store); [REES46 datasets page](https://rees46.com/en/datasets).\n"
        "- Acquisition: downloaded by the owner into `data/raw/` (git-ignored; never committed, R5/R6). The "
        "implementer did not download or modify the files.\n"
        "- License / attribution: the dataset page credits REES46 (Open CDP project) as the data provider; the exact "
        "license text must be copied from the Kaggle page by the owner before the report — **not verified by the "
        "implementer**. Cite the source pages above whenever the data or figures are shown.",
        "## Files and checksums",
        _checksum_table(raw, hdfs),
        "Local copy: `data/raw/` (kept; deleting it after the verified HDFS put is an owner decision, K2). "
        "HDFS copy: `hdfs://namenode:8020/raw/rees46/` (`python scripts/tasks.py hdfs-put-raw`, evidence "
        "`evidence/dataset/hdfs-raw.txt`).",
        "## Schema as read",
        "All 9 columns are read as strings (`event_time,event_type,product_id,category_id,category_code,brand,price,"
        "user_id,user_session`); `event_time` is parsed with `to_timestamp(event_time, \"yyyy-MM-dd HH:mm:ss z\")` "
        "in UTC (`spark.sql.session.timeZone=UTC`). Typing and validity rules for Silver are P3-T2.",
        "## Profile overview",
        dr.overview_table(profile),
        "## Event types",
        dr.event_type_table(profile),
        "## Null counts per column",
        dr.null_table(profile),
        "## Interaction skew",
        dr.skew_table(profile),
        "## October ∩ November overlap",
        dr.overlap_table(profile),
        "## Sampling rule (D-12) and sample sizes",
        "`sample_bucket = pmod(xxhash64(user_id), 100)` with `user_id` as the string read from the CSV (the Silver "
        "type); null `user_id` → bucket -1. `S1` = bucket 0, `S10` = buckets 0–9, `FULL` = all. The same rule "
        "applies to both months, so a sampled user keeps the complete history of both months.",
        dr.sample_table(profile),
        "## Implications",
        "Pairs `a / b` are October / November.",
        "\n".join(f"{i}. {text}" for i, text in enumerate(implications(profile), 1)),
        "## Processing record",
        f"- Profile job: `python scripts/tasks.py profile` → `adaptive_recommender.batch.profile_dataset` in "
        f"`spark-runner`; Spark {profile.get('spark_version')}; total runtime "
        f"{fmt(profile.get('runtime_seconds_total'))} s; " + ", ".join(f"`{k}={conf[k]}`" for k in conf_keys if k in conf)
        + ".\n"
        f"- Provenance: `git_head` `{prov.get('git_head')}`, `worktree_dirty` {prov.get('worktree_dirty')}, "
        f"`worktree_diff_sha256` `{prov.get('worktree_diff_sha256')}`.\n"
        "- Each month's CSV is scanned exactly twice (one aggregate grouped by `event_type`; one `GROUPING SETS` "
        "aggregate writing per-user/product/category/session counts as Parquet under the work directory); nothing "
        "is cached. All counts, distinct counts and quantiles are exact. Duplicate rows: "
        + next(iter(profile["months"].values()))["duplicates"].get("method", "exact") + ". Memory samples: "
        "`evidence/dataset/docker-stats-profile.txt`.\n"
        "- Supersedes the Week-3 draft (`origin/feature/w3-member1-batch-eval:docs/dataset.md`): its 0.1% pilot "
        "predicate is replaced by D-12 and its pending profile items are all measured above.",
        dr.runtime_table(profile),
        "## Reproduce",
        "```text\npython scripts/checksum_raw.py\npython scripts/tasks.py up\npython scripts/tasks.py hdfs-put-raw\n"
        "python scripts/tasks.py profile\npython scripts/render_dataset_md.py --profile "
        f"{profile_path}\n```",
    ]
    return "\n\n".join(parts) + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--profile", type=Path, required=True)
    parser.add_argument("--raw", type=Path, default=RAW_JSON)
    parser.add_argument("--hdfs", type=Path, default=HDFS_JSON)
    parser.add_argument("--output", type=Path, default=OUTPUT)
    args = parser.parse_args(argv)
    profile = json.loads(args.profile.read_text(encoding="utf-8"))
    raw = json.loads(args.raw.read_text(encoding="utf-8"))
    hdfs = json.loads(args.hdfs.read_text(encoding="utf-8")) if args.hdfs.is_file() else None
    try:
        rel = args.profile.resolve().relative_to(ROOT).as_posix()
    except ValueError:
        rel = args.profile.as_posix()
    args.output.write_text(render(profile, raw, hdfs, rel), encoding="utf-8")
    print(f"wrote {args.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
