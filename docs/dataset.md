# REES46 Dataset: Acquisition and Profile

<!-- GENERATED FILE: edit scripts/render_dataset_md.py, then re-run it. -->

> Tables and numbers below are generated from `evidence/dataset/profile-20261130T023521Z.json` (run `20261130T023521Z`), `evidence/dataset/raw-files.json` and `evidence/dataset/hdfs-raw.json` by `scripts/render_dataset_md.py`. No number in this file is typed by hand.

## Source

- Dataset: *eCommerce behavior data from multi category store* (REES46 Open CDP), files `2019-Oct.csv` and `2019-Nov.csv` only.
- Source pages: [Kaggle dataset (mkechinov)](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store); [REES46 datasets page](https://rees46.com/en/datasets).
- Acquisition: downloaded by the owner into `data/raw/` (git-ignored; never committed, R5/R6). The implementer did not download or modify the files.
- Source / attribution: REES46 eCommerce behavior data from multi category store (Open CDP project), Kaggle - cite this source whenever the data or figures are shown.

## Files and checksums

| File | Bytes | SHA-256 (local) | mtime (UTC) | Header as expected | HDFS blocks | HDFS replication | SHA-256 re-read from HDFS |
|---|---|---|---|---|---|---|---|
| `2019-Oct.csv` | 5,668,612,855 | `fedd938409b5f836ec89b39c861b13dad99fc7cd9beb1fddd97a2d50488b5b80` | 2026-11-29T13:48:32.793631+00:00 | yes | 43 | 1 | match |
| `2019-Nov.csv` | 9,006,762,395 | `addd9a27ed99abdece368019ebfba19568972c7fcbe949db3484aab8a3bcffec` | 2026-11-29T13:53:44.090901+00:00 | yes | 68 | 1 | match |

Local copy: `data/raw/` (kept; deleting it after the verified HDFS put is an owner decision, K2). HDFS copy: `hdfs://namenode:8020/raw/rees46/` (`python scripts/tasks.py hdfs-put-raw`, evidence `evidence/dataset/hdfs-raw.txt`).

## Schema as read

All 9 columns are read as strings (`event_time,event_type,product_id,category_id,category_code,brand,price,user_id,user_session`); `event_time` is parsed with `to_timestamp(event_time, "yyyy-MM-dd HH:mm:ss z")` in UTC (`spark.sql.session.timeZone=UTC`). Typing and validity rules for Silver are P3-T2.

## Profile overview

| Metric | 2019-10 (October) | 2019-11 (November) |
|---|---|---|
| Rows | 42,448,764 | 67,501,979 |
| event_time min (UTC) | 2019-10-01T00:00:00 | 2019-11-01T00:00:00 |
| event_time max (UTC) | 2019-10-31T23:59:59 | 2019-11-30T23:59:59 |
| event_time parse failures | 0 | 0 |
| event_time without ` UTC` suffix | 0 | 0 |
| Distinct users | 3,022,290 | 3,696,117 |
| Distinct products | 166,794 | 190,662 |
| Distinct category_id | 624 | 684 |
| Distinct category_code | 126 | 129 |
| Distinct category_key (D-05) | 498 | 538 |
| category_id with >1 category_code | 0 | 0 |
| Distinct brands | 3,445 | 4,201 |
| Distinct sessions | 9,244,421 (exact) | 13,776,050 (exact) |
| Sessions with >1 user_id | 348 | 591 |
| Exact-duplicate surplus rows (96-bit row fingerprint) | 30,220 | 100,519 |
| Duplicate groups (max copies) | 18,099 (41) | 57,553 (78) |
| price < 0 | 0 | 0 |
| price == 0 (share) | 68,673 (0.162%) | 188,088 (0.279%) |
| price unparseable | 0 | 0 |
| price min / max | 0 / 2,574.07 | 0 / 2,574.07 |
| Non-numeric user_id / product_id / category_id | 0 / 0 / 0 | 0 / 0 / 0 |
| `remove_from_cart` present | no | no |

## Event types

| event_type | 2019-10 (October) rows (share) | 2019-11 (November) rows (share) |
|---|---|---|
| `view` | 40,779,399 (96.067%) | 63,556,110 (94.154%) |
| `cart` | 926,516 (2.183%) | 3,028,930 (4.487%) |
| `purchase` | 742,849 (1.750%) | 916,939 (1.358%) |
| `remove_from_cart` | 0 (0.000%) | 0 (0.000%) |

## Null counts per column

| Column | 2019-10 (October) nulls (ratio) | 2019-11 (November) nulls (ratio) |
|---|---|---|
| `event_time` | 0 (0.000%) | 0 (0.000%) |
| `event_type` | 0 (0.000%) | 0 (0.000%) |
| `product_id` | 0 (0.000%) | 0 (0.000%) |
| `category_id` | 0 (0.000%) | 0 (0.000%) |
| `category_code` | 13,515,609 (31.840%) | 21,898,171 (32.441%) |
| `brand` | 6,113,008 (14.401%) | 9,218,235 (13.656%) |
| `price` | 0 (0.000%) | 0 (0.000%) |
| `user_id` | 0 (0.000%) | 0 (0.000%) |
| `user_session` | 2 (0.000%) | 10 (0.000%) |

## Interaction skew

| Month | Distribution | p50 | p90 | p99 | max | top-10 products share |
|---|---|---|---|---|---|---|
| 2019-10 (October) | events per user | 4 | 34 | 141 | 7,436 | – |
| 2019-10 (October) | events per product | 25 | 330 | 3,449 | 500,354 | 6.62% |
| 2019-11 (November) | events per user | 5 | 45 | 189 | 22,929 | – |
| 2019-11 (November) | events per product | 35 | 469 | 4,806.78 | 670,649 | 6.05% |

## October ∩ November overlap

| Key | October | November | Both | Both / October | Both / November | Jaccard |
|---|---|---|---|---|---|---|
| users (`user_id`) | 3,022,290 | 3,696,117 | 1,401,758 | 46.38% | 37.93% | 26.37% |
| products (`product_id`) | 166,794 | 190,662 | 150,580 | 90.28% | 78.98% | 72.79% |
| categories (`category_id`) | 624 | 684 | 617 | 98.88% | 90.20% | 89.29% |
| categories (`category_code`) | 126 | 129 | 126 | 100.00% | 97.67% | 97.67% |
| brands (`brand`) | 3,445 | 4,201 | 3,343 | 97.04% | 79.58% | 77.69% |

November events whose user also occurs in October (October-warm): 42,223,867 of 67,501,979 = **62.55%**.

## Sampling rule (D-12) and sample sizes

`sample_bucket = pmod(xxhash64(user_id), 100)` with `user_id` as the string read from the CSV (the Silver type); null `user_id` → bucket -1. `S1` = bucket 0, `S10` = buckets 0–9, `FULL` = all. The same rule applies to both months, so a sampled user keeps the complete history of both months.

| Sample | Month | Users | Events | Share of month events |
|---|---|---|---|---|
| S1 | 2019-10 (October) | 30,429 | 431,209 | 1.02% |
| S1 | 2019-11 (November) | 37,258 | 676,258 | 1.00% |
| S10 | 2019-10 (October) | 302,369 | 4,243,275 | 10.00% |
| S10 | 2019-11 (November) | 369,500 | 6,771,466 | 10.03% |

## Implications

Pairs `a / b` are October / November.

1. **Null categories → D-05.** `category_code` is null in 31.84% / 32.44% of rows (`category_id` null: 0 / 0). Dropping them would discard that share of the signal, so streaming, serving and evaluation use `category_key = coalesce(category_code, 'cid:' || category_id)`: 498 / 538 distinct keys versus 126 / 129 distinct `category_code` values. `brand` is null in 14.40% / 13.66% of rows (brand affinity has no signal there).
2. **`remove_from_cart` is absent** in both months (0 rows). Replay and offline evaluation never see it; only the live demo (`POST /events` from the browser) exercises the remove path, and its session weight cannot be evaluated offline.
3. **Sparsity.** `purchase` is 1.750% / 1.358% and `cart` 2.183% / 4.487% of events; the median user has 4 / 5 events (p99 141 / 189) and the median product 25 / 35; the top-10 products take 6.62% / 6.05% of events. Implicit feedback (views/carts weighted) is needed for ALS; purchases alone are too sparse.
4. **Cold start → K8.** 37.93% of November users (1,401,758 of 3,696,117) also occur in October; they produce 62.55% of November events. 78.98% of November products occur in October. The evaluation (§6, D-13) scores October-warm users; cold users get popularity/session routes and are reported separately.
5. **Sample sizes (D-12).** 2019-10 (October): S1 = 30,429 users / 431,209 events, S10 = 302,369 users / 4,243,275 events; 2019-11 (November): S1 = 37,258 users / 676,258 events, S10 = 369,500 users / 6,771,466 events.
6. **Identity and duplicates.** `user_session` is null in 2 / 10 rows and `user_id` in 0 / 0; 348 / 591 sessions carry more than one `user_id`. Exact-duplicate surplus rows: 30,220 / 100,519 — Silver keeps them with a distinct `dup_ordinal` (D-07) and counts them.
7. **Timestamps.** `event_time` parse failures with `yyyy-MM-dd HH:mm:ss z`: 0 / 0; values without the ` UTC` suffix: 0 / 0. Non-numeric `user_id`: 0 / 0, `product_id`: 0 / 0.

## Processing record

- Profile job: `python scripts/tasks.py profile` → `adaptive_recommender.batch.profile_dataset` in `spark-runner`; Spark 3.5.8; total runtime 1,090.40 s; `spark.master=local[4]`, `spark.driver.memory=4g`, `spark.sql.shuffle.partitions=32`, `spark.sql.adaptive.enabled=true`, `spark.sql.session.timeZone=UTC`, `spark.sql.legacy.timeParserPolicy=CORRECTED`.
- Provenance: `git_head` `cef684973b70546ddf1b938c787c9e8ae786da03`, `worktree_dirty` True, `worktree_diff_sha256` `1adc1292f795e682e01baa20b96845a393b0c41031c31edeedb0654f16b5e561`.
- Each month's CSV is scanned exactly twice (one aggregate grouped by `event_type`; one `GROUPING SETS` aggregate writing per-user/product/category/session counts as Parquet under the work directory); nothing is cached. All counts, distinct counts and quantiles are exact. Duplicate rows: rows grouped by a 96-bit fingerprint of all 9 source columns (xxhash64 + murmur3 hash over the columns with NULL replaced by a sentinel); expected colliding pairs ~ n^2 / 2^97 (< 1e-13 for n = 7e7); surplus = rows beyond the first copy. Memory samples: `evidence/dataset/docker-stats-profile.txt`.
- Supersedes the Week-3 draft (`origin/feature/w3-member1-batch-eval:docs/dataset.md`): its 0.1% pilot predicate is replaced by D-12 and its pending profile items are all measured above.

| Aggregate group (s) | 2019-10 (October) | 2019-11 (November) |
|---|---|---|
| scan1_basic | 107 | 255.60 |
| scan2_keys_write | 284 | 370.60 |
| users_stats | 3.1 | 1.4 |
| products_stats | 1.1 | 0.6 |
| categories_stats | 1.2 | 0.6 |
| sessions_stats | 22.9 | 16.5 |
| duplicates_stats | 0.9 | 0.4 |
| samples_stats | 0.9 | 0.5 |
| **month total** | 421.10 | 646.20 |

## Reproduce

```text
python scripts/checksum_raw.py
python scripts/tasks.py up
python scripts/tasks.py hdfs-put-raw
python scripts/tasks.py profile
python scripts/render_dataset_md.py --profile evidence/dataset/profile-20261130T023521Z.json
```
