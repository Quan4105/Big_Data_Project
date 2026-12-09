# Adaptive session-aware product recommendations on REES46 - project report

Every number in this report is copied from an evidence file or from a reviewer row (REVIEW-...) in `docs/implementation-plan-plan2.md` §11,
cited next to it. Numbers are not re-rounded. "Not measured" means no evidence exists. Decisions are `D-xx` in `docs/decision-log.md`.
All runtimes were measured with `spark.sql.iceberg.vectorization.enabled=false` (P3A-C4). Everything ran on **one physical machine**
(Windows host, 16 GB RAM, Docker Desktop WSL2 VM with 9.71 GB / 6 CPUs - machine block of `evidence/benchmarks/b1/20261201T105739Z-iceberg_q1.json`).

---

## 1. Problem and the 5 Vs

**Problem.** An e-commerce shop wants a recommendation shelf that reflects both the long-term taste of a user (learned offline from history) and
what the user is doing *right now* in the current session (learned online from click events within seconds). The project builds both paths on a
public clickstream, serves them through one API and shows the shelf change live in a browser.

| V | What it means here | Measured (source) |
|---|---|---|
| Volume | Two raw REES46 CSV files kept in HDFS | `2019-Oct.csv` 5,668,612,855 bytes, `2019-Nov.csv` 9,006,762,395 bytes; 42,448,764 + 67,501,979 rows (`docs/dataset.md`, generated from `evidence/dataset/profile-20261130T023521Z.json`); 109,950,743 rows in Silver (REVIEW-P3A); HDFS 111 blocks (43 + 68) (REVIEW-P2-1) |
| Velocity | November events replayed through Kafka as a live stream, plus browser clicks | Replay producer reaches 26-29k events/s while the replay query sustains about 4.5k events/s (REVIEW-P5-1, run `20261201T054115Z`); benchmarked at 1,000 and 2,500 events/s (`evidence/benchmarks/SUMMARY.md`, B5) |
| Variety | Structured events (9 string columns) with a semi-structured category path; browser events through the API; invalid events to a DLQ | `category_code` null in 13,515,609 October rows (31.840%) and 21,898,171 November rows (32.441%); `brand` null 14.401% / 13.656% (`docs/dataset.md`) |
| Veracity | Duplicates, missing session ids, sessions shared by several users, zero prices, a missing event type | exact-duplicate surplus rows 30,220 / 100,519; null `user_session` 2 / 10; sessions with more than one `user_id` 348 / 591; `price == 0` 68,673 (0.162%) / 188,088 (0.279%); `remove_from_cart` 0 rows in both months (`docs/dataset.md`) |
| Value | Session-aware ranking beats session-unaware and popularity rankings on next-event prediction | Test NDCG@10: ALS+Session+Expansion (chosen config) 0.1120 [0.1092, 0.1147] vs Popularity+Session 0.0987 [0.0964, 0.1010] vs ALS only 0.0380 [0.0363, 0.0396] (`evidence/eval/EVAL_SUMMARY.md`) |

## 2. Architecture

```text
 raw CSV (data/raw) --hdfs-put-raw--> HDFS /raw/rees46
                                          |  Spark batch (spark-runner container)            [BATCH LAYER]
                                          v
        Iceberg catalog "lake" on HDFS: bronze.rees46_events -> silver.events (+ quality.*) -> gold.* -> gold.als_candidates
                                          |  publish (seed Cassandra from one Gold + one ALS run_id)
                                          v
 Cassandra: recommendation_candidates, product_stats, category_popularity, user_brand_affinity   [SERVING LAYER]
            session_intent_v2  <------------------------------------------------------------+
                                          ^                                                 |
 Silver November S10 -> replay producer -> Kafka ecommerce.replay --+                       |
 Browser (React) -> FastAPI POST /events -> Kafka ecommerce.live  ---+-> Spark Structured Streaming   [SPEED LAYER]
                                                                       parse/validate -> DLQ (ecommerce.dlq)
                                                                       watermark 10 min -> dedup event_id -> 30-min windows
                                          |
 FastAPI GET /recommendations/{user} = common/scoring.py: ALS candidates + decayed session intent + popularity + brand, fallbacks
                                          |
 React/Vite UI (polls until the session intent is newer than the click's server ingest_time)
```

(Full diagram: plan §3.1; components: `deploy/`, `src/adaptive_recommender/{batch,streaming,serving,common}`, `api/main.py`, `web/`.)

**Lambda mapping (D-01).** *Batch layer* = Spark jobs over the immutable raw files in HDFS and Iceberg (Bronze -> Silver -> Gold -> ALS), re-run
per `run_id`. *Speed layer* = Kafka + Spark Structured Streaming that turns each click into a 30-minute session-intent row in Cassandra within
seconds. *Serving layer* = Cassandra + FastAPI; the merge of both views happens at request time in one scoring module (`common/scoring.py`, D-10).

**Why not Kappa.** Kappa would recompute everything from one replayable log. Here the two views are of a different nature: the long-term model is
an ALS factorisation over a whole month with a time-split validation, which is a batch computation over the 42,448,764 October rows (S10: 4,243,275, `docs/dataset.md`); the speed layer only keeps
short-lived 30-minute windows. Replaying a month through the stream to retrain ALS would add nothing and the course material names
recommendations as the canonical Lambda example (D-01). The cost of Lambda - two code paths - is limited by sharing the key and category rules
(`common/keys.py`, `common/lake_rules.py`) and the scoring module.

**Spark Structured Streaming vs Flink.** Flink is a true record-at-a-time engine with lower latency and richer event-time state; Structured
Streaming works in micro-batches. Flink was ruled out (D-11) because the batch layer already runs on Spark: one engine, one image
(`deploy/spark/Dockerfile`), one set of transformations shared by the stream job and its tests, and RocksDB state with checkpoints in HDFS. The
price is latency: event -> state latency is bound by the micro-batch duration (chapter 10), which is seconds, not milliseconds - enough for a
shelf that a person looks at.

## 3. Data

Source: REES46 "eCommerce behavior data from multi category store", files `2019-Oct.csv` and `2019-Nov.csv` (`docs/dataset.md`; the license text
is still to be copied by the owner, P2-C4). Profile run `20261130T023521Z`: October 42,448,764 rows, 3,022,290 users, 166,794 products; November
67,501,979 rows, 3,696,117 users, 190,662 products (`docs/dataset.md`).

- **Event types:** view 96.067% / 94.154%, cart 2.183% / 4.487%, purchase 1.750% / 1.358% (October / November); `remove_from_cart` is absent
  (D-23), so its session weight can only be exercised by the live demo (`docs/dataset.md`).
- **Category key (D-05):** `category_code` is null in about a third of the rows, so every component uses
  `category_key = coalesce(category_code, 'cid:' || category_id)`: 498 / 538 distinct keys (`docs/dataset.md`).
- **Overlap / cold start:** 37.93% of November users (1,401,758 of 3,696,117) also occur in October and produce 62.55% of November events;
  78.98% of November products occur in October (`docs/dataset.md`).
- **Samples (D-12):** `sample_bucket = pmod(xxhash64(user_id string), 100)`; S10 = buckets 0-9 = 302,369 users / 4,243,275 events in October and
  369,500 users / 6,771,466 events in November (`docs/dataset.md`). Batch models, the replay and the evaluation use S10.
- **Distribution shift (P2-C3):** November has about twice October's cart share (2.183% vs 4.487%, `docs/dataset.md`; 0.0218 vs 0.0449 in
  `evidence/eval/EVAL_SUMMARY.md`). Models and popularity are trained on October only, so the November evaluation runs under a shifted
  distribution.

## 4. Storage

- **HDFS** (`apache/hadoop:3.3.6`, one NameNode and one DataNode, replication 1, 128 MB blocks): raw files under `/raw/rees46`; `hdfs fsck`
  HEALTHY, 111 blocks, sha256 in HDFS equal to the local files (REVIEW-P2-1, `evidence/dataset/hdfs-raw.json`). Spark checkpoints and the ALS
  model also live in HDFS.
- **Iceberg** (D-02), Hadoop catalog `lake`, warehouse `hdfs://namenode:8020/warehouse`:
  - **Bronze** `bronze.rees46_events`: the 9 raw string columns plus `_source_file`, `_ingested_at`, `_job_id`; append-only, a second load of a
    file is refused (`batch/build_bronze.py`).
  - **Silver** `silver.events`: typed columns, `event_id` (D-07), `category_key`, `sample_bucket`, partitioned by `days(event_time)`; invalid rows
    go to `quality.invalid_events`; re-running a month replaces exactly that month (`batch/build_silver.py`).
  - **Gold** `gold.*`: product stats, category popularity, user profiles (with a pivot), brand affinity, implicit feedback, ALS candidates;
    partitioned by `identity(run_id)` (`batch/build_gold.py`).
- **Versioned outputs:** every Gold / ALS output is stored per `run_id` and never overwritten by another run; the serving seed names exactly one
  Gold run and one ALS run (P3-T8, D-25). The demo, the evaluation and the benchmarks are pinned to Gold `20261130T085535Z` and ALS
  `20261130T122844Z` (`evidence/eval/EVAL_SUMMARY.md`). The Airflow demo run made new ids (`20261202T025145Z`, `20261202T025146Z`) without
  touching the pinned ones (REVIEW-P11-T2). There is **no retention policy** yet (future work, chapter 16).
- **Partition pruning pays off** (B1, `evidence/benchmarks/SUMMARY.md`): a 7-day October query reads 74.0 MiB from Iceberg in 1.56 s median vs
  395.1 MiB from a flat Parquet copy in 3.74 s and 5,408.6 MiB from the raw CSV in 19.50 s; Iceberg scanned 56 files and skipped 174.
- **Why the Hadoop catalog and why Trino is cut (D-36):** the Hadoop catalog needs no extra service (a metadata directory in HDFS), which fits the
  memory budget. Trino cannot use an Iceberg Hadoop catalog; it would need a REST or JDBC catalog for both Spark and Trino (REVIEW-P11-T2), so
  P11-T1 (Trino) stays cut.
- **Cassandra serving model** (`deploy/cassandra/init.cql`): one table per query. `recommendation_candidates` partition `user_id`, clustering
  `rank` (one partition read per request); `product_stats` keyed by `product_id`; `category_popularity` partition `category_key`, clustering
  `rank` (plus a `__global__` partition with 200 rows, REVIEW-P4-1); `user_brand_affinity` per user; `session_intent_v2` partition
  `(user_key, user_session)`, clustering `(category_key, window_start)`, TTL 2 days, written only by the stream (D-08). Lake and fixture data are
  in separate keyspaces `ecommerce` / `ecommerce_fixture` (D-25). Seeded counts: 9,838,950 / 115,879 / 32,083 / 692,480 (REVIEW-P4-1).
- **CAP, replication factor, quorum:** Cassandra is an AP store with tunable consistency: with replication factor RF, a read at QUORUM and a write
  at QUORUM overlap (R + W > RF) and give read-your-writes; at ONE they do not. Here RF = 1 on a single node
  (`init.cql`: `SimpleStrategy`, `replication_factor: 1`), so every consistency level touches the one replica: reads are consistent, but there is **no availability
  under a node failure** (R3 shows the outage). In a real cluster the choice would be RF 3 with LOCAL_QUORUM for the session-intent writes and
  reads, or ONE for lower latency accepting a stale shelf for a moment. Quorum behaviour was **not measured** (single node).

## 5. Batch pipeline

```text
HDFS raw CSV -> Bronze (as landed) -> quality(bronze) -> Silver (typed, deduplicated ids, invalid rows) -> quality(silver)
             -> Gold (S10, October only) -> quality(gold) -> ALS train + candidates -> quality(als) -> publish (Cassandra)
```

- **Bronze:** per file the rows equal the profile (42,448,764 / 67,501,979); 208.6 s and 300.2 s wall for the two loads
  (`evidence/batch/resources-bronze-20261130T065409Z.json`, `-20261130T065754Z.json`).
- **Silver:** reconciles `bronze_rows = silver_rows + invalid_rows` per file; `event_id` unique over all 109,950,743 rows (REVIEW-P3A).
- **Quality gates (fail-closed, D-11):** declarative checks are appended to `lake.quality.check_results`; a downstream job refuses to run unless the
  latest check run of its input passed (`batch/quality.py`, `require_gate`). Silver 12/12 PASS, Gold 18/18, ALS 12/12 (REVIEW-P3A, REVIEW-P3-1).
  A Bronze layer gate was added for the DAG (row counts vs the profile, known files, lineage columns; `quality --layer bronze`).
- **Gold** run `20261130T085535Z` (S10, October): 302,369 user profiles, 115,879 products, 2,327,564 (user, product) implicit-feedback pairs
  (REVIEW-P3A); 553.2 s wall (`evidence/batch/resources-gold-20261130T085535Z.json`).
- **Course techniques** (`evidence/batch/course-evidence-20261130T125318Z.md`, S10 October, 4243275 Silver rows): a window function (rolling
  7-day views per category, `Exchange hashpartitioning` + `Window` in the plan), the Gold pivot / unpivot, broadcast and sort-merge join plans
  (both `BroadcastHashJoin` and `SortMergeJoin` present, REVIEW-P3-1), partition pruning, caching and an Iceberg demo on `lake.scratch.*`
  only; the measured comparisons are the P7 benchmarks (chapter 10).
- **Airflow DAG (P11-T2, D-36):** `deploy/airflow/dags/daily_batch.py` runs `mount_check -> sensor_raw_input -> bronze -> quality_bronze -> silver
  -> quality_silver -> gold -> quality_gold -> train_als -> quality_als -> publish`. Each task only calls a repository module in the
  `spark-runner` container; the skip logic lives in the modules (`--skip-if-loaded`, `--skip-if-current`). The owner's run
  `manual__2026-12-02T02:51:45+00:00` succeeded with 11 of 11 tasks green in **54 min 11 s** (REVIEW-P11-T2; screenshots
  `evidence/airflow/grid_green_manual_02122026.png`, `evidence/airflow/graph.png`). Task times (`evidence/airflow/run-manual__2026-12-02T02-51-45_00-00/timings.md`):
  bronze 52 s (skipped: already landed), quality_silver 465 s, gold 489 s, train_als 1629 s, publish 256 s.
- **Static dataset:** the DAG uses `--month 10 --sample S10` because REES46 is a fixed historical dump; a real deployment would parameterise the
  month and the sample by the DAG run's logical date (`{{ logical_date }}`) and process only the new day (REVIEW-P11-T2).

## 6. ALS (long-term preferences)

`batch/train_als.py` (evidence `evidence/eval/als-tuning-20261130T122844Z.json`):

- Input: implicit feedback of S10 October with weights view 1 / cart 3 / purchase 5 (`config/ranking.json`); time split train Oct 1-24,
  validation Oct 25-31; 1,846,109 train pairs, 55,184 validation users, 349,455 validation pairs known to train out of 527,667 (P3-C4: the
  validation truth keeps only users and items known to train, and recommendations are not filtered for train-seen items).
- Grid (D-18): rank {16, 32} x regParam {0.01, 0.1}, alpha 10, maxIter 10, implicit preferences, seed 42. Validation NDCG@10 / precision@10:

| rank | regParam | NDCG@10 | precision@10 | fit s |
|---|---|---|---|---|
| 16 | 0.01 | 0.09653176021909024 | 0.04326435198608293 | 76.9 |
| 16 | 0.1 | 0.09724266725765789 | 0.043084952160046396 | 74.7 |
| 32 | 0.01 | 0.10819741187949315 | 0.047183966367062916 | 89.2 |
| 32 | 0.1 | 0.10806394745614961 | 0.0470208756161206 | 87.8 |

- Chosen: rank 32, regParam 0.01, refit on the whole of October; model and index mappings saved in HDFS; Top-50 candidates for the 196,779 S10
  users with at least 3 interactions = 9,838,950 rows (`als-tuning-20261130T122844Z.json`, REVIEW-P3-1). The reviewer's own ALS loop picked the
  same winner (REVIEW-P3-1). Total runtime 1357.1 s (`als-tuning-20261130T122844Z.json`).
- **ALS Top-50 ceiling:** only 0.149 of the test targets are inside a user's ALS Top-50 at all (0.070 in category_shift points), so no weighting of
  ALS scores can exceed that hit rate (`evidence/eval/EVAL_SUMMARY.md`, candidate-pool ceiling).
- **ALS share of the result is small (P6-C2):** ALS alone reaches test NDCG@10 0.0380; the chosen hybrid reaches 0.1120 but with ALS weight 0.10,
  and most of the lift comes from session intent plus category expansion (chapter 9).

## 7. Streaming (speed layer)

`src/adaptive_recommender/streaming/stream_events.py`, Compose service `spark-stream` (driver 3 GB):

- **Input:** Kafka `ecommerce.replay` (6 partitions) and `ecommerce.live` (3 partitions); invalid events (schema, types, missing keys, event time
  more than 5 s ahead of ingest) go to `ecommerce.dlq` (D-15).
- **Two intent queries, one per topic (D-28):** a replay backlog cannot delay live clicks; each query has its own watermark and checkpoint.
- **State:** watermark 10 minutes on `event_time`, `dropDuplicatesWithinWatermark(event_id)`, tumbling 30-minute windows per
  `(user_key, user_session, category_key)`, RocksDB state store, update mode, `foreachBatch` upsert into `session_intent_v2` (D-09). State is
  bounded: in the 10-minute replay run `20261201T054115Z` state rows peaked at 179,687 and ended at 11,391 (REVIEW-P5-1).
- **Late events (B7, P7-C1):** Spark drops a late row only when the END of its 30-minute window is already behind the watermark, not when its own
  event time is behind the watermark. With 232 copies injected 7 minutes late, 42 were dropped at a 2-minute watermark and 0 at 5 and 10 minutes;
  injected = accepted + dropped in every run (`evidence/benchmarks/SUMMARY.md`, B7). The reviewer's own prediction for a watermark lag of 0-3 min was
  42 to 19 drops (2 min), 19 to 0 (5 min) and 0 (10 min) (REVIEW-P7-1).
- **Delivery guarantee:** at-least-once from the checkpoint plus an idempotent upsert on the Cassandra primary key
  `((user_key, user_session), category_key, window_start)`. In R1 a kill after 3 batches and a restart from the same checkpoint gave a final table
  equal to an independent ground truth: 161,740 expected rows = 161,740 actual, 0 missing, 0 extra, 0 mismatches (REVIEW-P8-1, run
  `20261201T160755Z`). This is one kill point, not a proof of exactly-once.
- **Benchmark repetitions (D-32):** the three 60 s windows of one benchmark run are labelled `windows`, not independent repetitions; run-to-run
  spread comes from three independent 2,500 events/s runs.
- **Latency:** chapter 10. P5 end-to-end numbers were produced with the hypothesis config `2026-11-29-hypothesis` (P6-C3): click -> first state
  7.11 s (e2e v2 run `20261201T062302Z`, REVIEW-P5-1); with the chosen config `2026-12-01-p6-validated` the reviewer's e2e v2 run measured
  8.25 s (REVIEW-P6-1).

## 8. Serving and re-ranking

- **API** (`api/main.py`, FastAPI): `POST /events` validates the event, stamps the server `ingest_time` and produces to Kafka; it never writes
  session state (D-08). `GET /recommendations/{user_key}` reads Cassandra and ranks with `common/scoring.py` (D-10), the same module the
  offline evaluation uses. `GET /users/{user_key}/intent` returns the decayed category shares.
- **Score:** `w_als x norm(ALS) + w_intent x session intent + w_pop x popularity + w_brand x brand affinity`, with decayed (half-life) category
  shares of the current session and expansion of the top session categories with their popular items; chosen weights 0.10 / 0.65 / 0.20 / 0.05,
  half-life 5 (D-30, `config/ranking.json` version `2026-12-01-p6-validated`).
- **Routes and fallbacks:** `known_user` (ALS candidates exist), `session_only` (no candidates, but session intent), `global_popular` (nothing:
  the 200-row global popularity list). **45.6%** of November S10 sessions are cold (user without ALS candidates) and are served only by the
  session and popularity routes (`evidence/eval/EVAL_SUMMARY.md`).
- **category_shift:** a point whose session's dominant category differs from the user's October favourite category (`evaluation/points.py`);
  74.6% of all evaluation points (`evidence/eval/EVAL_SUMMARY.md`). It describes the session moving away from the user's history, which is
  exactly the case the speed layer is for.
- **Kafka down (D-34):** `POST /events` has one hard deadline of 2.3 s (`KAFKA_DELIVERY_TIMEOUT_S` + 0.3 s) for creating the producer and sending.
  Before the fix R4 measured 503 answers after 3.0-8.0 s; after it 2.32-2.33 s (`evidence/recovery/r4-kafka-outage-api-20261201T151415Z.json`)
  and 2.31 s in the reviewer's probe (REVIEW-P10-1).

## 9. Evaluation

Protocol (plan §6, D-13): next-event prediction on S10 November sessions of October-warm users with at least 2 events; binary relevance, K = 10,
the ranking uses only the session prefix; validation = sessions starting Nov 1-7 (28,343 points), test = Nov 8-30 (110,471 points); 95% bootstrap
CIs over sessions (`evidence/eval/EVAL_SUMMARY.md`). The weights were chosen on validation only from a frozen 72-config grid; the test split was
scored exactly twice (chosen and hypothesis config, `evidence/eval/test-runs.json`).

Test, NDCG@10 over all points (`evidence/eval/EVAL_SUMMARY.md`):

| system | NDCG@10 [95% CI] | HitRate@10 [95% CI] |
|---|---|---|
| popularity | 0.0257 [0.0245, 0.0269] | 0.0519 [0.0491, 0.0547] |
| ALS only | 0.0380 [0.0363, 0.0396] | 0.0702 [0.0673, 0.0726] |
| ALS + session (chosen config) | 0.0547 [0.0525, 0.0567] | 0.0937 [0.0905, 0.0969] |
| popularity + session (chosen config) | 0.0987 [0.0964, 0.1010] | 0.1838 [0.1804, 0.1874] |
| **ALS + session + expansion, chosen `2026-12-01-p6-validated` (D-30)** | **0.1120 [0.1092, 0.1147]** | **0.2037 [0.1997, 0.2084]** |
| ALS + session + expansion, hypothesis `2026-11-29-hypothesis` | 0.0722 [0.0698, 0.0742] | 0.1521 [0.1482, 0.1561] |

- **P6-C2 - where the lift comes from:** the gain over Popularity+Session is real but modest (0.1120 vs 0.0987, CIs disjoint); ALS alone is far
  below, its candidate pool caps the hit rate at 0.149, and the chosen weights give ALS only 0.10. Most of the lift comes from **session intent
  plus category expansion**, not from ALS. ALS helps where the session stays in the user's usual category: same_category NDCG@10 ALS 0.1144 vs
  popularity 0.0513 (`evidence/eval/EVAL_SUMMARY.md`).
- **P6-C1 - product trade-off:** with the validated weights the persona's live shelf flips from 1 to 10 of 10 smartphones after 4 clicks, and the
  baseline rank 1 of a known user is explained by popularity (0.20 > ALS 0.10) (REVIEW-P6-1). The offline optimum favours **strong short-term
  adaptation and weak long-term personalisation**, because the next-event target mostly stays in the session's category. These numbers do not
  show long-term personalisation quality and are not claimed to.
- **P6-C3:** P5 latency numbers used the hypothesis config `2026-11-29-hypothesis`; they are always quoted with that config_version (chapter 7).
- **Time-to-adapt** (category_shift sessions with at least 6 events, test): the chosen hybrid reaches 3 of the Top-10 in the session's dominant
  category in 91.9% of sessions within 5 events vs 8.6% for ALS only (`evidence/eval/EVAL_SUMMARY.md`).
- **Limits of the claim:** results hold for S10, October-warm users, next-event prediction; nothing is claimed for cold users (45.6% of sessions);
  the chosen config is a boundary optimum of a small grid (`evidence/eval/EVAL_SUMMARY.md`).

## 10. Benchmarks (P7, `evidence/benchmarks/SUMMARY.md`)

Protocol: one factor changed per benchmark, 1 warm-up + 5 measured repetitions for batch queries, median and spread, Kafka and Cassandra stopped
for batch benchmarks (plan §7). B4 and B6 were cut (D-18).

- **B1 storage and pruning:** Q1 (7 October days) CSV 19.50 s / flat Parquet 3.74 s / Iceberg 1.56 s median; Q2 (`sample_bucket = 0`) flat
  Parquet 2.54 s / Iceberg 0.47 s (33 files read, 197 skipped).
- **B2 joins:** small dimension broadcast hint 2.10 s, sort-merge 2.53 s, AQE (chose broadcast) 1.69 s; for a 3,022,290-row dimension
  (`xlarge_user_agg_full_october`) broadcast 3.02 s, sort-merge 3.21 s, AQE (chose sort-merge) 3.46 s. **The plan's "inappropriate broadcast"
  case was not reproduced:** broadcasting a 3M-row / 46 MB dimension did not fail on a 4 GB driver (REVIEW-P7A).
- **B3 caching:** cycle of persist + 3 actions: none 4.47 s, `cache()` 4.01 s, `MEMORY_AND_DISK` 3.96 s, `DISK_ONLY` 3.89 s. `cache()` holds 59.9
  MiB and `MEMORY_AND_DISK` 28.8 MiB for the same 30 partitions because in PySpark `StorageLevel.MEMORY_AND_DISK` is the serialized level while
  `DataFrame.cache()` stores deserialized objects (REVIEW-P7A).
- **B5 streaming throughput and latency:** at 1,000 events/s p50 / p95 / p99 4,768.40 / 8,984.20 / 9,626.60 ms; at 2,500 events/s 5,568.50 /
  10,537.90 / 11,505.50 ms, none saturated. Three independent 2,500 events/s runs: p95 10,537.90 / 10,236.10 / 10,853.70 ms, stdev 252.16 ms.
  **Latency is bound by the micro-batch duration**, not by the input rate: batch p95 9,486.40 ms at 1k and 11,719.50 ms at 2.5k against a 2 s
  trigger (REVIEW-P7-1). The sweep stopped at 2.5k because the 16 GB host ran out of memory at 5k (abort at 939 MB free, D-33); the capacity
  bound comes from P5 run `20261201T054115Z` (offered 5k events/s, sustained about 4.5k events/s, lag peak 224,313, D-33). The sweep does not
  locate the saturation rate.
- **B7 watermark:** see chapter 7 (42 / 0 / 0 dropped of 232 at 2 / 5 / 10 min).

## 11. Fault tolerance (P8, `evidence/recovery/`)

| Test | What was done | Result |
|---|---|---|
| R1 kill + restart stream | 500,000 events pre-loaded, `docker kill` after 3 batches, restart on the same checkpoint | final table equals the ground truth (161,740 rows, 0 / 0 / 0 / 0); first batch 34.8 s and lag 0 after 118.5 s (owner re-run `20261201T160755Z`, REVIEW-P8-1); 32.3 s / 119.5 s in `r1-kill-restart-20261201T153820Z.json` |
| R2 duplicate replay | same 50,000 events sent twice back to back, then again, then again after advancing the watermark | table equal to a single run (17,031 rows, event_count sum 50,000); after the watermark moved, 50,000 of 50,000 re-sent rows dropped as late (`r2-duplicate-replay-20261201T153336Z.json`) |
| R3 Cassandra outage | Cassandra stopped about 67 s during a 150,000-event replay | the query died on the first failed write and **the container restart policy** (`on-failure`) brought it back: 4 restarts; first batch 32.8 s after Cassandra was healthy; final state = ground truth, 48,554 rows (`r3-cassandra-outage-20261201T154442Z.json`) |
| R4 Kafka down at the API | `docker stop` Kafka, 5 POSTs | 5 of 5 answered 503 in 2.32-2.33 s after the D-34 fix (3.0-8.0 s before it, `evidence/recovery/r4-before-fix/`); 202 again 4.5 s after Kafka started, API not restarted (`r4-kafka-outage-api-20261201T151415Z.json`) |
| R5 API killed | API container killed while a client polled | 6 of 23 polls failed, 200 again 5.0 s after the restart, identical recommendations (`r5-restart-api-20261201T151607Z.json`) |

Honest reading: each test has **one** failure point (one kill moment, one outage length) - it shows the mechanism, it does not prove it for every
moment. R3 recovery relies on the container restart policy, not on retries inside the query. **P8-C3:** a POST that times out at the 2.3 s
deadline may still be delivered later by its worker thread; the client was told 503 and may retry, so an event can arrive twice; the stream's
`event_id` dedup removes such duplicates only within the watermark.

## 12. Kubernetes (P9, D-17, D-35)

`python scripts/tasks.py deploy-smoke` builds the images, creates a kind cluster, applies `deploy/k8s/` with the tags pinned, waits for the
rollout and checks the NodePorts. The owner's clean run `evidence/deploy/kind-smoke-20261202T012859Z.txt` passed: all 8 pods Ready, 0 restarts,
health 200, recommendations non-empty, event 202, web and web proxy 200; kind node 2.97 GiB of the VM; host free memory 4,527 / 1,252 / 1,222 MB
(REVIEW-P9-1). Deleting one of the 2 API pods while a client polled every 0.5 s: 40 of 40 polls 200, the replacement pod Ready within 25 s
(REVIEW-P9-1).

**Scope (P9-C1):** Kubernetes runs the **serving layer only** - API (2 replicas), web (nginx), Cassandra (1 replica, 1 GB heap) and Kafka (one
KRaft broker) - on the small fixture data (`deploy/k8s/seed-data/`, keyspace `ecommerce_fixture`). Spark batch and streaming stay on Compose
(memory; D-17), so in the cluster a click reaches Kafka but does not change the session intent. The base YAMLs are untagged; `deploy-smoke` is
the supported path (README, P9-N1).

## 13. Monitoring (P10)

The API exposes `GET /metrics` (Prometheus text): requests and latency histogram per route template, recommendation route counter, Kafka produce
failures by reason (`api/metrics.py`). Reviewer probe with Kafka stopped: two POSTs -> 503 in 2.31 s each and
`api_kafka_produce_failures_total{reason="timeout"} 2` (REVIEW-P10-1); sample scrape `evidence/metrics/api-metrics-sample-20261202T015020Z.txt`.
Monitoring is **API-level only**: no Prometheus server, no Grafana dashboard, no streaming exporter (P10-T2/T3 cut, D-18); stream health is read
from the progress and lag JSONL files (`data/generated/metrics/`).

## 14. Orchestration (P11-T2, D-36)

Airflow 2.9.3 (Compose profile `airflow`, never started by default) orchestrates the **batch layer only**; the streaming job runs continuously
without it. The DAG is thin (chapter 5), paused at creation, `catchup=False`, one retry; the demo run is S10 and publishes into a scratch keyspace
`ecommerce_airflow_demo`, never into `ecommerce` (serving tables unchanged: 9,838,950 / 115,879 / 32,083 / 692,480, REVIEW-P11-T2). Airflow
starts jobs on the host Docker daemon through the mounted socket; `--project-directory $HOST_PROJECT_DIR` makes the `.:/app` bind mount resolve
to the real repository (proved by `evidence/airflow/mount-check-airflow-tasks-test-20261202.txt`). Owner run: 54 min 11 s, 11 of 11 tasks
green (REVIEW-P11-T2). Trino (P11-T1) and Great Expectations / dbt (P11-T3) stay cut (D-36).

## 15. Demo (`docs/report/DEMO.md`)

Recorded run 2026-12-04 16:30:13-16:31:17 UTC, headless browser (`evidence/screenshots/demo-run.json`, REVIEW-P12.1-polish):

| Step | Observed |
|---|---|
| 1 persona 251924925 (known user) | route Known user; long-term shelf (`demo-01-shelf.png`) |
| 2 four clicks on smartphones | "updated in 6.6 s" after the last click, 9,775 ms from the first; shelf re-ranked to smartphones (`demo-02-click-update.png`) |
| 3 anonymous user | route Cold-start fallback (`demo-03-fallback-anonymous.png`) |
| 4 API killed (R5) | error state 9,740 ms and header Warning 9,746 ms after the kill (`demo-04-api-killed.png`) |
| 5 API restarted | health 200 after 2,474 ms, identical shelf (`demo-05-api-back.png`) |
| 6 Kafka stopped (R4) | 503 KAFKA_UNAVAILABLE 2,390 ms after the click, shelf still visible (`demo-06-kafka-down.png`) |
| 7 Kafka back | accepted in 272 ms, "updated in 5.5 s" (`demo-07-kafka-back.png`) |
| 8 `/metrics` | `api_kafka_produce_failures_total{reason="timeout"} 3.0` (`demo-08-metrics.png`) |

The header shows the serving path (API + Cassandra); event-intake failures appear per event in the timeline and in `/metrics` (REVIEW-P12.1-polish).

## 16. Limitations and future work

- **Single machine:** everything runs on one 16 GB Windows host with a Docker Desktop VM of 9.71 GB; host free memory came close to the 1,000 MB
  stop line several times (demo bring-up 1,087 MB, REVIEW-P12.1; kind smoke 1,222 MB, REVIEW-P9-1; B5 2.5k run 1,038 MB, REVIEW-P7-1; a 5k B5 run
  aborted at 939 MB, D-33). Replication factor 1 everywhere (HDFS, Kafka, Cassandra): no node failure is survivable.
- **Throughput:** the replay query sustains about 4.5k events/s (REVIEW-P5-1); the benchmark sweep covers only 1k and 2.5k events/s (D-33).
- **Latency:** seconds, bound by the micro-batch duration (B5); not suitable for sub-second use cases without another engine.
- **Model:** long-term personalisation is weak in the chosen operating point (P6-C1); ALS Top-50 covers only 0.149 of test targets; cold users
  (45.6% of sessions) get session and popularity routes only; the model is October-only under a November distribution shift (P2-C3).
- **Evaluation:** S10 only, next-event target, binary relevance; FULL Gold was not run (P3-C5); the weight grid was small and the optimum lies on
  its boundary.
- **P5-C3:** the stream does not land raw events in Bronze (P5-T7 not done), so streamed events are not in the lake.
- **P5-C6:** the Plan 1a table `live_recommendations` still exists in both keyspaces and is unused.
- **P8-C3:** a timed-out POST can still be delivered later; duplicates are removed only within the watermark.
- **Fault tests:** one failure point each; R3 relies on the container restart policy.
- **Kubernetes:** serving layer only, fixture data, kind on one node (P9-C1).
- **Monitoring:** API-level only (P10-T2/T3 cut).
- **Orchestration:** batch only, fixed month 10 / S10; no retention policy for the versioned Gold / ALS run_ids (they accumulate in HDFS) -
  future work: retention by age with the pinned runs exempt, and Iceberg snapshot expiry.
- **Cut items (D-18, D-36):** B4, B6, P10-T2/T3 (Prometheus server, Grafana, stream exporter), P11-T1 Trino (needs a REST/JDBC catalog),
  P11-T3 Great Expectations / dbt, P5-T7 Bronze stream landing.
- **Data license:** the REES46 license text is still to be copied by the owner (P2-C4).

## 17. Lessons learned

- **Measure before claiming.** Several defects were found only by running the real thing: the API took 3.0-8.0 s to answer 503 with Kafka down
  (fixed with one deadline, D-34); the browser shelf hung without a fetch timeout when the API died (fixed in `web/src/App.jsx`, REVIEW-P12.1); the
  producer's `--rate` applied per worker and doubled the offered load in the first B5 runs (archived in
  `evidence/benchmarks/b5/invalid-rate-per-worker-20261201/`).
- **The host, not the engine, is the limit on one machine.** Memory stopped or shaped several runs (D-33, REVIEW-P9-1, REVIEW-P12.1); recording host
  free memory with an abort line kept partial evidence honest instead of producing wrong numbers.
- **Name what a repetition is.** Three windows of one streaming run are not three independent runs (D-32); the run-to-run spread needed separate runs.
- **Read the mechanism, not the expectation.** The B7 drops did not follow the event-time rule we expected; the window-end rule explained them (P7-C1).
- **Offline optimum vs product.** The best validated weights make the shelf follow the session almost completely; that is a product decision to
  state, not a hidden side effect (P6-C1).
- **Keep failed runs.** Every failed or superseded run is kept next to the valid one with a WHY.txt, so reviewers can check what changed.

## Appendix A - reproduction commands

```bash
python scripts/tasks.py build && python scripts/tasks.py up               # images, Compose stack (HDFS, Kafka, Cassandra)
python scripts/tasks.py e2e-fixture                                       # fixture end to end (keyspace ecommerce_fixture)
python scripts/tasks.py hdfs-put-raw && python scripts/tasks.py profile   # raw files -> HDFS, dataset profile (docs/dataset.md)
python scripts/tasks.py bronze && python scripts/tasks.py silver --month 10 && python scripts/tasks.py silver --month 11
python scripts/tasks.py gold --sample S10 && python scripts/tasks.py train-als --gold-run-id <gold run_id>
python scripts/tasks.py seed-cassandra --gold-run-id <gold run_id> --als-run-id <als run_id>
python scripts/tasks.py export-replay                                      # November S10 replay files
python scripts/tasks.py e2e --passes 1                                     # e2e v2 on the lake data (stream + API)
python scripts/tasks.py eval --stage validation|grid|test [--test-label chosen|hypothesis]   # P6 evaluation (test: each config once)
python scripts/tasks.py bench b1|b2|b3|b5|b7 && python scripts/tasks.py summarize-bench
python scripts/tasks.py recovery r1|r2|r3|r4|r5
python scripts/tasks.py deploy-smoke && python scripts/tasks.py deploy-down
python scripts/tasks.py airflow-up && python scripts/tasks.py airflow-run && python scripts/tasks.py airflow-down
python scripts/tasks.py test-unit
```

Demo: `docs/report/DEMO.md`. Full FULL-data jobs stop Kafka and Cassandra first (P2-C2).

## Appendix B - evidence index

| Topic | Files |
|---|---|
| Dataset profile | `docs/dataset.md`, `evidence/dataset/profile-20261130T023521Z.json`, `evidence/dataset/hdfs-raw.json` |
| Batch runs, resources | `evidence/batch/` (manifests, `resources-*.json`, `course-evidence-20261130T125318Z.md`) |
| ALS | `evidence/eval/als-tuning-20261130T122844Z.json` (and the Airflow run `als-tuning-20261202T025146Z.json`) |
| Evaluation | `evidence/eval/EVAL_SUMMARY.md`, `eval-*.json`, `grid-20261201T065847Z.json`, `test-runs.json`, `chosen-config.json` |
| Benchmarks | `evidence/benchmarks/SUMMARY.md`, `b1/`, `b2/`, `b3/`, `b5/` (+ `rate-vs-latency.png`), `b7/` (+ `late-events.png`) |
| Streaming / e2e | `evidence/commands/e2e-v2-*.json`, `evidence/batch/stream-summary-*.json`, `evidence/commands/live-under-replay-*.json` |
| Recovery | `evidence/recovery/r1-*.json` ... `r5-*.json` (+ `.md`), failed attempts in sub-folders |
| Kubernetes | `evidence/deploy/kind-smoke-20261202T012859Z.txt`, `kind-smoke-20261201T164811Z.txt` |
| Monitoring | `evidence/metrics/api-metrics-sample-20261202T015020Z.txt` |
| Airflow | `evidence/airflow/` (import checks, mount proof, owner run folder, Grid / Graph screenshots) |
| Demo | `docs/report/DEMO.md`, `evidence/screenshots/demo-run.json`, `evidence/screenshots/demo-0*.png` |
| Decisions / reviews | `docs/decision-log.md`, `docs/implementation-plan-plan2.md` §11 |
