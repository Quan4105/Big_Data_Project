# Adaptive session-aware product recommendations on REES46

*Course project report - Big Data and Storage. A Lambda-architecture recommender on a public e-commerce clickstream: HDFS + Apache Iceberg +
Spark for the batch layer, Kafka + Spark Structured Streaming for the speed layer, Cassandra + FastAPI + React for serving.*

**How to read the numbers.** Every number in this report is copied from an evidence file in the repository, named next to it, and is not
re-rounded. Where a number was checked by the project reviewer rather than read from a single file, the text carries a tag such as **[T4]**;
Appendix C maps each tag to the review record, design decision or open issue behind it. "Not measured" means that no evidence exists. All Spark
runtimes were measured with Iceberg vectorised reads switched off (`spark.sql.iceberg.vectorization.enabled=false`) **[T28]**. Everything ran on
**one physical machine**: a Windows host with 16 GB RAM and a Docker Desktop WSL2 virtual machine with 9.71 GB and 6 CPUs (machine block of
`evidence/benchmarks/b1/20261201T105739Z-iceberg_q1.json`).

A shorter, more technical version of this report (written for the code reviewer) is kept unchanged in `docs/report/REPORT-v1-technical.md`.

## Table of contents

- Abstract
- 1 Introduction
- 2 Problem and the 5 Vs
- 3 Architecture
- 4 Data
- 5 Storage: HDFS, Iceberg and Cassandra
- 6 Batch pipeline
- 7 Long-term preferences with ALS
- 8 Speed layer: Kafka and Structured Streaming
- 9 Serving and re-ranking
- 10 Evaluation
- 11 Benchmarks
- 12 Fault tolerance
- 13 Kubernetes deployment
- 14 Monitoring
- 15 Orchestration with Airflow
- 16 Live demo
- 17 Scope, assumptions and future work
- 18 Lessons learned
- 19 Conclusion
- Appendix A - reproduction commands
- Appendix B - evidence index
- Appendix C - traceability

## Abstract

Online shops show a "recommended for you" shelf that is usually computed overnight from a user's history and therefore ignores what the user
is doing right now. This project builds a recommender that combines both signals on the public REES46 clickstream (109,950,743 events over two
months). A batch layer stores the raw files in HDFS, refines them into Apache Iceberg tables (Bronze, Silver, Gold) with Spark, and trains an
implicit-feedback ALS model that produces Top-50 candidates per user. A speed layer sends every click through Kafka into Spark Structured
Streaming, which keeps 30-minute session-intent windows with a 10-minute watermark and writes them into Cassandra. A FastAPI service merges
both views at request time with one shared scoring function and a React page shows the shelf changing a few seconds after a click. On held-out
November sessions the chosen configuration reaches NDCG@10 0.1120 against 0.0987 for popularity with session intent and 0.0380 for ALS alone;
most of the gain comes from the session signal. The report explains the storage and streaming mechanisms behind these results, the measured
latency (seconds, bounded by the micro-batch duration), failure behaviour, and the limits of a single 16 GB machine.

## 1. Introduction

### 1.1 Goal

The goal is a recommendation shelf that follows two time scales at once:

- the **long-term taste** of a user, learned offline from a month of history, and
- the **short-term intent** of the current session, learned online from click events within seconds.

Both must be computed with big-data tools on a realistically large public dataset, stored in systems that fit each access pattern, and shown
working end to end in a browser.

### 1.2 Objectives

| # | Objective | Where it is answered |
|---|---|---|
| O1 | Land the raw data in a distributed file system and build a versioned lakehouse with quality checks | Chapters 5, 6 |
| O2 | Train a long-term model on the batch layer and publish its candidates to a serving store | Chapters 7, 9 |
| O3 | Turn live clicks into session intent with a fault-tolerant stream processor | Chapter 8 |
| O4 | Serve one merged ranking through an API and a web UI, with fallbacks for unknown users | Chapters 9, 16 |
| O5 | Show offline that session awareness improves ranking quality, with confidence intervals | Chapter 10 |
| O6 | Measure the storage, join, caching, streaming and late-data behaviour of the engines | Chapter 11 |
| O7 | Test failures of each component and describe the recovery honestly | Chapter 12 |
| O8 | Deploy, monitor and orchestrate the system within the limits of one laptop | Chapters 13-15 |

*Table 1 - Project objectives.*

### 1.3 Scope

The system covers the two REES46 months October and November 2019; a 10% user sample (S10) for model training, evaluation and the streaming
replay; one Compose stack with HDFS, Kafka, Cassandra and Spark; a Kubernetes (kind) deployment of the serving layer; and Airflow for the
batch chain. It runs on one 16 GB laptop, so every system uses replication factor 1; host free memory came close to the 1,000 MB safety line
several times (chapter 17). The scope statements that bound the reported numbers are collected in chapter 17.

### 1.4 Contributions

1. A working Lambda pipeline from raw CSV in HDFS to a browser shelf that re-ranks in about 4-9 seconds after a click (chapter 16).
2. A versioned Iceberg lakehouse (Bronze, Silver, Gold per run id) with fail-closed quality gates and an Airflow DAG that ran green
   (chapters 5, 6, 15).
3. One scoring module used by both the API and the offline evaluation, so the evaluated ranking is exactly the served ranking (chapter 9).
4. An offline evaluation with bootstrap confidence intervals that separates the contribution of ALS, session intent and category expansion
   (chapter 10).
5. Measured benchmarks and failure tests, including two findings that contradicted the initial expectations: the late-event rule of Spark and
   the absence of a broadcast failure (chapters 11, 12).

## 2. Problem and the 5 Vs

An e-commerce shop wants a shelf that reflects both who the user is and what the user is looking for right now. The 5 Vs below describe why
this is a big-data problem in this project and what was measured for each.

| V | What it means here | Measured (source) |
|---|---|---|
| Volume | Two raw REES46 CSV files kept in HDFS | `2019-Oct.csv` 5,668,612,855 bytes, `2019-Nov.csv` 9,006,762,395 bytes; 42,448,764 + 67,501,979 rows (`docs/dataset.md`, generated from `evidence/dataset/profile-20261130T023521Z.json`); 109,950,743 rows in Silver **[T4]**; HDFS 111 blocks (43 + 68) **[T3]** |
| Velocity | November events replayed through Kafka as a live stream, plus browser clicks | Replay producer reaches 26-29k events/s while the replay query sustains about 4.5k events/s (run `20261201T054115Z`) **[T3]**; benchmarked at 1,000 and 2,500 events/s (`evidence/benchmarks/SUMMARY.md`, B5) |
| Variety | Structured events (9 string columns) with a semi-structured category path; browser events through the API; invalid events to a dead-letter topic | `category_code` null in 13,515,609 October rows (31.840%) and 21,898,171 November rows (32.441%); `brand` null 14.401% / 13.656% (`docs/dataset.md`) |
| Veracity | Duplicates, missing session ids, sessions shared by several users, zero prices, a missing event type | exact-duplicate surplus rows 30,220 / 100,519; null `user_session` 2 / 10; sessions with more than one `user_id` 348 / 591; `price == 0` 68,673 (0.162%) / 188,088 (0.279%); `remove_from_cart` 0 rows in both months (`docs/dataset.md`) |
| Value | Session-aware ranking beats session-unaware and popularity rankings on next-event prediction | Test NDCG@10: ALS + session + expansion (chosen configuration) 0.1120 [0.1092, 0.1147] vs popularity + session 0.0987 [0.0964, 0.1010] vs ALS only 0.0380 [0.0363, 0.0396] (`evidence/eval/EVAL_SUMMARY.md`) |

*Table 2 - The 5 Vs of the project (October / November where two values are given).*

Volume alone (5,668,612,855 + 9,006,762,395 bytes of CSV) does not fit the memory of the 9.71 GB virtual machine, so every batch step must stream through the data
in partitions; this is the reason for HDFS blocks, Iceberg partition pruning and Spark rather than a single-process tool. Velocity forces a
second path: a nightly batch job cannot react to a click within seconds. Veracity forces explicit rules for keys and duplicates before any
model is trained (chapter 4).

## 3. Architecture

### 3.1 Components

```mermaid
flowchart LR
  subgraph Batch["Batch layer"]
    RAW["raw CSV<br/>data/raw"] -->|hdfs-put-raw| HDFS["HDFS /raw/rees46"]
    HDFS --> BR["Iceberg Bronze<br/>bronze.rees46_events"]
    BR --> SI["Iceberg Silver<br/>silver.events + quality.*"]
    SI --> GO["Iceberg Gold<br/>gold.* per run_id"]
    GO --> ALS["ALS train<br/>gold.als_candidates"]
  end
  subgraph Speed["Speed layer"]
    SI -->|November S10 export| RP["replay producer"]
    RP --> KR["Kafka ecommerce.replay<br/>6 partitions"]
    KL["Kafka ecommerce.live<br/>3 partitions"]
    KR --> SS["Spark Structured Streaming<br/>watermark 10 min, dedup, 30-min windows"]
    KL --> SS
    SS -->|invalid events| DLQ["Kafka ecommerce.dlq"]
  end
  subgraph Serving["Serving layer"]
    GO -->|seed one Gold + one ALS run| CS[("Cassandra<br/>candidates, product_stats,<br/>category_popularity, brand affinity")]
    ALS --> CS
    SS -->|upsert| SIV[("Cassandra<br/>session_intent_v2")]
    WEB["React UI"]
    API["FastAPI<br/>common/scoring.py"] --> CS
    API --> SIV
    WEB -->|GET /recommendations| API
  end
  WEB -->|POST /events| API
  API -->|produce, key = user_key| KL
```

*Figure 1 - Components and data paths (Mermaid; the code lives in `deploy/`, `src/adaptive_recommender/{batch,streaming,serving,common}`,
`api/main.py`, `web/`).*

The system follows the **Lambda architecture** **[T1]**:

- The **batch layer** keeps the master data set (the immutable raw files in HDFS and their Iceberg refinements) and recomputes the long-term
  views from it: product and category popularity, user brand affinity, and ALS candidates. Each run writes a new run id and never overwrites
  an earlier one.
- The **speed layer** looks only at recent events. Kafka buffers them and Spark Structured Streaming turns each click into a row of
  "session intent" (how strongly the current session points at each category) in Cassandra within seconds.
- The **serving layer** stores both views in Cassandra, one table per query, and merges them at request time in one scoring module
  (`common/scoring.py`) **[T18]**.

### 3.2 From a click to a new shelf

```mermaid
sequenceDiagram
  participant U as Browser (React)
  participant A as FastAPI
  participant K as Kafka ecommerce.live
  participant S as Structured Streaming
  participant C as Cassandra
  U->>A: POST /events (view / cart / purchase)
  A->>A: validate, stamp server ingest_time
  A->>K: produce (key = user_key), wait for ack, deadline 2.3 s
  A-->>U: 202 accepted (or 503 KAFKA_UNAVAILABLE)
  S->>K: read new offsets (trigger every 2 s)
  S->>S: watermark, dedup event_id, add to 30-min window
  S->>C: upsert session_intent_v2 row
  loop every 1 s, at most 15 s
    U->>A: GET /recommendations/{user}?user_session=...
    A->>C: read candidates + popularity + intent
    A->>A: score with common/scoring.py
    A-->>U: shelf (+ intent time)
  end
  U->>U: stop polling when intent is newer than the click's ingest_time
```

*Figure 2 - Data flow of one click (poll interval and limit from `web/src/App.jsx`; trigger from `src/adaptive_recommender/common/config.py`;
deadline from `api/main.py`).*

The API never writes session state itself **[T11]**: the only writer of `session_intent_v2` is the stream job. This keeps one code path for
intent (replayed and live events are aggregated by the same transformation) and makes the shelf update a real end-to-end measurement of the
speed layer.

### 3.3 Why Lambda and not Kappa

Kappa would compute everything from one replayable log with one stream engine. Here the two views have a different nature. The long-term
model is an ALS factorisation over a whole month with a time-split validation: a batch computation over the 42,448,764 October rows (S10:
4,243,275, `docs/dataset.md`). The speed layer keeps only short-lived 30-minute windows. Replaying a month through the stream to retrain ALS
would add nothing, and recommendations are the course's canonical Lambda example **[T1]**. The usual cost of Lambda - two code paths that can
drift apart - is limited by sharing the key and category rules (`common/keys.py`, `common/lake_rules.py`, checked by a unit test that compares
the Python and Spark versions) and the scoring module.

### 3.4 Why Spark Structured Streaming and not Flink

Flink is a record-at-a-time engine with lower latency and richer event-time state. Structured Streaming works in micro-batches. Flink was
ruled out **[T13]** because the batch layer already runs on Spark: one engine, one container image (`deploy/spark/Dockerfile`), one set of
transformations shared by the stream job and its tests, and RocksDB state with checkpoints in HDFS. The price is latency: event-to-state
latency is bound by the micro-batch duration (chapter 11), which is seconds, not milliseconds. That is enough for a shelf that a person looks
at; it would not be for fraud detection or bidding.

## 4. Data

Source: REES46 "eCommerce behavior data from multi category store", files `2019-Oct.csv` and `2019-Nov.csv` (`docs/dataset.md`).
Each row is one event with 9 columns: `event_time`, `event_type`, `product_id`,
`category_id`, `category_code`, `brand`, `price`, `user_id`, `user_session`. Profile run `20261130T023521Z`: October 42,448,764 rows,
3,022,290 users, 166,794 products; November 67,501,979 rows, 3,696,117 users, 190,662 products (`docs/dataset.md`).

### 4.1 What the profile showed and the rules it led to

- **Event types:** view 96.067% / 94.154%, cart 2.183% / 4.487%, purchase 1.750% / 1.358% (October / November). `remove_from_cart` is
  absent **[T29]**, so its negative session weight can only be exercised by the live demo (`docs/dataset.md`).
- **Category key.** `category_code` (a readable path such as `electronics.smartphone`) is null in about a third of the rows, so every
  component uses `category_key = coalesce(category_code, 'cid:' || category_id)` **[T5]**: 498 / 538 distinct keys (`docs/dataset.md`).
  Without this rule a third of all events would have no category and could never contribute to session intent.
- **User key.** `user_key = user_id`, or `anon:<user_session>` when the user id is missing **[T5]** (`common/keys.py`). The same value is the
  Kafka message key (chapter 8).
- **Event id.** The raw data has no event id and contains exact duplicates. Silver builds a deterministic id: the SHA-256 of user id, session,
  event time, event type, product id and the ordinal of the row among identical rows (`common/lake_rules.py`) **[T5]**. Re-running Silver
  gives the same ids; the stream uses the same id to drop duplicates.
- **Overlap and cold start:** 37.93% of November users (1,401,758 of 3,696,117) also occur in October and produce 62.55% of November events;
  78.98% of November products occur in October (`docs/dataset.md`). Most November users therefore have no long-term history: the system needs
  fallbacks (chapter 9).
- **Samples:** `sample_bucket = pmod(xxhash64(user_id string), 100)`; S10 = buckets 0-9 = 302,369 users / 4,243,275 events in October and
  369,500 users / 6,771,466 events in November (`docs/dataset.md`) **[T6]**. Hashing the user id keeps whole user histories together, so a
  sampled user has all of their events. Batch models, the replay and the evaluation use S10.
- **Distribution shift:** November has about twice October's cart share (2.183% vs 4.487%, `docs/dataset.md`; 0.0218 vs 0.0449 in
  `evidence/eval/EVAL_SUMMARY.md`) **[T7]**. Models and popularity are trained on October only, so the November evaluation runs under a
  shifted distribution.

### 4.2 Silver columns

| Column | Type | Meaning |
|---|---|---|
| `event_id` | string | SHA-256 deterministic id (rule above) |
| `event_time` | timestamp | parsed from the raw UTC string |
| `event_type` | string | view, cart, purchase (remove_from_cart never occurs) |
| `product_id`, `category_id` | bigint | typed ids |
| `category_code`, `brand` | string | nullable as in the raw data |
| `category_key` | string | `category_code` or `cid:<category_id>` |
| `price` | double | typed price |
| `user_id`, `user_session` | string | as in the raw data |
| `dup_ordinal`, `exact_duplicate` | int, boolean | position among identical natural keys; whether the row repeats the previous one exactly |
| `sample_bucket` | int | 0-99 hash bucket of the user, -1 without a user id |
| `event_date`, `event_hour`, `month` | date, int, int | derived for filters |
| `_source_file`, `_silver_run_id` | string | lineage |

*Table 3 - Columns of `lake.silver.events` (`src/adaptive_recommender/batch/build_silver.py`). Rows that fail parsing go to
`lake.quality.invalid_events` with a reason.*

## 5. Storage: HDFS, Iceberg and Cassandra

The project uses three storage systems, each for one access pattern: HDFS for large immutable files read sequentially, Iceberg tables on HDFS
for analytical scans with filters, and Cassandra for small key lookups at request time.

### 5.1 HDFS - how it works in this system

HDFS splits each file into large blocks (128 MB here) and stores each block on DataNodes; the NameNode keeps only metadata - the namespace
(paths, permissions) and, for each file, the list of its blocks and their locations. A client asks the NameNode where the blocks are and then
reads them directly from the DataNodes, so many Spark tasks can read different blocks of one file in parallel. Replication (normally 3 copies
on different nodes) gives fault tolerance and more places to schedule a task next to its data.

In this project HDFS (`apache/hadoop:3.3.6`) runs one NameNode and one DataNode with **replication 1**: the raw files under `/raw/rees46` fill
111 blocks (43 for October and 68 for November); `hdfs fsck` reported HEALTHY and the SHA-256 of each file in HDFS equals that of the local file
**[T3]** (`evidence/dataset/hdfs-raw.json`). As a check of the block arithmetic: 5,668,612,855 bytes of October data divided into 128 MiB
blocks need 43 blocks, the last one partially filled. Each block becomes at least one Spark input split, which is why the CSV scan in the
storage benchmark ran 44 tasks (chapter 11). Spark streaming checkpoints and the saved ALS model also live in HDFS. With one DataNode and
replication 1 a disk failure loses data; the raw files are also kept locally, which is the only protection on this machine.

### 5.2 Iceberg - how it works in this system

Apache Iceberg is a table format: data stays in Parquet files on HDFS, and a tree of metadata files describes which files belong to the table
at each point in time.

```text
catalog (Hadoop: a version-hint file in hdfs://namenode:8020/warehouse/<db>/<table>/metadata)
  └── table metadata JSON (schema, partition spec, list of snapshots, current snapshot id)
        └── snapshot = one commit (append, overwrite)
              └── manifest list (one entry per manifest, with partition value ranges)
                    └── manifest files (one entry per data file: path, partition value, row count,
                         per-column min / max / null counts)
                          └── Parquet data files
```

*Figure 3 - Iceberg metadata layers as used here (Hadoop catalog `lake`, warehouse `hdfs://namenode:8020/warehouse`).*

Three properties of this design are used directly:

- **Atomic commits and snapshots.** A Spark job writes new data files and then swaps the table's current metadata pointer in one step. A
  reader sees either the old snapshot or the new one, never half a load. A failed job leaves only unreferenced files, not a broken table.
- **Hidden partitioning.** Silver is partitioned by `days(event_time)`: the partition value is derived from the column, so a query that
  filters on `event_time` is pruned without knowing the partition layout.
- **File skipping from metadata.** Before reading any data, the planner reads the manifests and discards every file whose partition value or
  column range cannot match the filter.

The storage benchmark shows the effect (`evidence/benchmarks/SUMMARY.md`, B1): a query over 7 October days scanned 56 Iceberg files and
**skipped 174** of the October files. The skipped files belong to the other days of the month: their partition value (`days(event_time)`)
lies outside the 7-day range, so they are excluded from the manifest entries alone and never opened. The query read 74.0 MiB in 1.56 s
(median), against 395.1 MiB in 3.74 s for a flat Parquet copy - which can only use Parquet row-group statistics after opening each of its 32
files - and 5,408.6 MiB in 19.50 s for the raw CSV, which must be read and parsed completely. A point filter `sample_bucket = 0` skipped 197
files because Silver is written ordered by `sample_bucket` within each day, so each file's min/max range for that column is narrow.

**Lake layers.**

- **Bronze** `bronze.rees46_events`: the 9 raw string columns plus `_source_file`, `_ingested_at`, `_job_id`; append-only, a second load of
  the same file is refused (`batch/build_bronze.py`). Bronze is the "as landed" copy that later layers can always be rebuilt from.
- **Silver** `silver.events`: typed and keyed (Table 3), partitioned by `days(event_time)`; invalid rows go to `quality.invalid_events`;
  re-running a month replaces exactly that month's partitions (`batch/build_silver.py`).
- **Gold** `gold.*`: feature and serving tables, partitioned by `identity(run_id)` (Table 4).

| Gold table | Content |
|---|---|
| `gold.product_stats` | per product: category, brand, event counts, unique users, average price, `weighted_count` = views + 3 carts + 5 purchases, `popularity_score` = min-max normalised `log1p(weighted_count)` |
| `gold.category_popularity` | top-100 products per `category_key` by `weighted_count` (window `row_number`) |
| `gold.user_profiles` | per user totals, spending, favourite category and brand, price statistics, conversion rate, active days, sessions, median gap between events of a session (custom aggregate), and a pivot of event counts over the top-10 categories |
| `gold.pivot_categories` | mapping of the pivot columns to category keys |
| `gold.user_category_long` | the pivot unpivoted back to long form |
| `gold.user_brand_affinity` | top-5 brands per user with their share |
| `gold.implicit_feedback` | (user, product, rating = weighted sum of interactions), the ALS input |
| `gold.als_candidates` | Top-50 ALS candidates per user (written by the ALS job) |

*Table 4 - Gold tables (`src/adaptive_recommender/batch/build_gold.py`, `train_als.py`). Every table carries `run_id`, `sample_name`,
`updated_at`.*

**Versioned outputs.** Every Gold and ALS output is stored per run id and never overwritten by another run; the serving seed names exactly one
Gold run and one ALS run **[T9]**. The demo, the evaluation and the benchmarks are pinned to Gold `20261130T085535Z` and ALS `20261130T122844Z`
(`evidence/eval/EVAL_SUMMARY.md`). The Airflow demonstration run created new ids (`20261202T025145Z`, `20261202T025146Z`) without touching the
pinned ones **[T17]**. Every run id and every Iceberg snapshot is kept, so any earlier result can be re-read (retention: section 17.2).

### 5.3 Why a Hadoop catalog

An Iceberg catalog answers one question: "which metadata file is the current one for table X?". The Hadoop catalog answers it with a file in
the table's own HDFS directory (a version hint next to the table metadata) and needs no extra service: no metastore database and no catalog
server have to run next to HDFS, Kafka, Cassandra and Spark, which fits the memory budget of one machine **[T2]**. Commits stay atomic because
a new metadata version becomes current in one file operation, and every Spark job (batch, evaluation, benchmarks) reaches the tables through
the same `lake` catalog configuration.

### 5.4 Cassandra - how it works in this system

Cassandra is a wide-column store designed **query first**: a table is built for one query, the partition key decides which node holds a row
(by hashing it onto a token ring), and the clustering columns sort the rows inside a partition. A read that names one partition key is a
single lookup on one replica set, which is what a request path needs. There are no joins; data is duplicated across tables instead.

| Table | Partition key | Clustering | TTL | Written by | Read for |
|---|---|---|---|---|---|
| `recommendation_candidates` | `user_id` | `rank` | none | publish (ALS run) | the user's Top-50 ALS candidates |
| `product_stats` | `product_id` | - | none | publish (Gold run) | category, brand, popularity of candidates |
| `category_popularity` | `category_key` | `rank` | none | publish (Gold run) | popular items of a session category (expansion), global list in partition `__global__` |
| `user_brand_affinity` | `user_id` | `brand_rank` | none | publish (Gold run) | the user's brand shares |
| `session_intent_v2` | `(user_key, user_session)` | `category_key`, `window_start` | 172,800 s (2 days) | stream job only | the session's windowed category scores |

*Table 5 - Cassandra tables (`deploy/cassandra/init.cql`).*

For one shelf request the API reads one partition of `recommendation_candidates`, one partition of `session_intent_v2` (all windows and
categories of the current session come back sorted in one read), one partition of `user_brand_affinity`, the product rows of the candidates,
and the `category_popularity` partitions of at most two session categories. No query scans the table. The 2-day TTL lets Cassandra expire old
session rows by itself. Lake and fixture data are in separate keyspaces `ecommerce` and `ecommerce_fixture` **[T9]**. Seeded row counts:
9,838,950 candidates, 115,879 product rows, 32,083 category-popularity rows, 692,480 brand-affinity rows; the global popularity partition holds
200 rows **[T10]**.

**CAP, replication factor and quorum.** Cassandra favours availability and partition tolerance and offers tunable consistency. With
replication factor RF, a read at consistency level R replicas and a write at W replicas overlap when R + W > RF; QUORUM on both sides gives
read-your-writes, ONE on both sides does not. Here RF = 1 on a single node (`init.cql`: `SimpleStrategy`, `replication_factor: 1`), so every
consistency level touches the one replica: reads are consistent, but there is **no availability under a node failure** (test R3 in chapter 12
shows the outage). In a real cluster the choice would be RF 3 with LOCAL_QUORUM for the session-intent writes and reads, or ONE for lower
latency while accepting a shelf that is stale for a moment. Quorum behaviour was **not measured** (single node).

## 6. Batch pipeline

```text
HDFS raw CSV -> Bronze (as landed) -> quality(bronze) -> Silver (typed, deterministic ids, invalid rows) -> quality(silver)
             -> Gold (S10, October only) -> quality(gold) -> ALS train + candidates -> quality(als) -> publish (Cassandra)
```

### 6.1 How it works in this system

Every step is a Spark job in the `spark-runner` container that reads Iceberg tables through the `lake` catalog and writes new Iceberg
snapshots. Spark splits each input into partitions (HDFS blocks for CSV, Parquet files or row groups for Iceberg), runs one task per partition
on the executor cores, and exchanges data between stages only where a grouping or join needs all rows of a key together (a *shuffle*). Most
of the design choices below are about keeping shuffles and full scans small on a 9.71 GB machine.

- **Bronze:** per file the row count equals the profile (42,448,764 / 67,501,979); 208.6 s and 300.2 s wall time for the two loads
  (`evidence/batch/resources-bronze-20261130T065409Z.json`, `-20261130T065754Z.json`).
- **Silver:** parses types, builds `category_key`, `sample_bucket` and the deterministic `event_id` (chapter 4), and sends unparsable rows to
  the invalid table. It reconciles `bronze_rows = silver_rows + invalid_rows` per file; `event_id` is unique over all 109,950,743 rows **[T4]**.
- **Gold** run `20261130T085535Z` (S10, October): 302,369 user profiles, 115,879 products, 2,327,564 (user, product) implicit-feedback pairs
  **[T4]**; 553.2 s wall time (`evidence/batch/resources-gold-20261130T085535Z.json`). The job asserts in code that its input ends before
  2019-11-01, so no November information can leak into the model.
- **Publish** copies one Gold run and one ALS run into the Cassandra tables of Table 5.

### 6.2 Quality gates

Declarative checks (row counts, null rates, key uniqueness, value ranges, reconciliation) are appended to `lake.quality.check_results`. The
gates are **fail-closed** **[T13]**: a downstream job refuses to start unless the latest check run of its input passed (`batch/quality.py`,
`require_gate`). A bad Silver run therefore cannot silently feed Gold, and a bad Gold run cannot be published. Results: Silver 12/12 PASS
**[T4]**, Gold 18/18 and ALS 12/12 **[T14]**. A Bronze gate (row counts against the profile, known files, lineage columns;
`quality --layer bronze`) was added for the Airflow DAG.

### 6.3 Course techniques on the batch layer

Recorded in `evidence/batch/course-evidence-20261130T125318Z.md` (S10 October, 4243275 Silver rows):

- a **window function** (rolling 7-day views per category; the physical plan shows `Exchange hashpartitioning` followed by `Window`, i.e. a
  shuffle by category and then an ordered scan per partition);
- **pivot / unpivot** in Gold (`user_profiles` and `user_category_long`);
- a **custom aggregate**: the median gap between consecutive events of a session per user, done in one grouped pass with `applyInPandas`
  because no built-in aggregate orders and differences the rows of a group before taking a median;
- **broadcast and sort-merge joins**: both `BroadcastHashJoin` and `SortMergeJoin` appear in the executed plans **[T14]**;
- partition pruning, caching, and an Iceberg demonstration on `lake.scratch.*` only.

The measured comparisons of these techniques are the benchmarks of chapter 11.

### 6.4 The Airflow DAG

`deploy/airflow/dags/daily_batch.py` runs `mount_check -> sensor_raw_input -> bronze -> quality_bronze -> silver -> quality_silver -> gold
-> quality_gold -> train_als -> quality_als -> publish` (Figure 4). Each task only calls a repository module in the `spark-runner` container;
the skip logic lives in the modules (`--skip-if-loaded`, `--skip-if-current`), so the DAG holds no business logic. The owner's run
`manual__2026-12-02T02:51:45+00:00` succeeded with 11 of 11 tasks green in **54 min 11 s** **[T17]** (Figure 5). Task times
(`evidence/airflow/run-manual__2026-12-02T02-51-45_00-00/timings.md`): bronze 52 s (skipped: already landed), quality_silver 465 s, gold
489 s, train_als 1629 s, publish 256 s.

![Airflow graph of the daily_batch DAG](../../evidence/airflow/graph.png)

*Figure 4 - Graph view of the `daily_batch` DAG: a linear chain where every layer is followed by its quality gate
(`evidence/airflow/graph.png`).*

![Airflow grid of the green owner run](../../evidence/airflow/grid_green_manual_02122026.png)

*Figure 5 - Grid view of the owner's run, 11 of 11 tasks green (`evidence/airflow/grid_green_manual_02122026.png`).*

**Static dataset.** The DAG uses `--month 10 --sample S10` because REES46 is a fixed historical dump. A real deployment would parameterise the
month and the sample by the DAG run's logical date (`{{ logical_date }}`) and process only the new day **[T17]**.

## 7. Long-term preferences with ALS

### 7.1 How implicit ALS works

The shop has no ratings, only behaviour. Implicit-feedback ALS (alternating least squares) turns each (user u, item i) pair into two numbers:

- a **preference** p_ui = 1 if the user interacted with the item (r_ui > 0), otherwise 0;
- a **confidence** c_ui = 1 + alpha * r_ui, so that items the user bought or carted several times count more than a single view.

It then looks for a user vector x_u and an item vector y_i of length **rank** that minimise

```text
  sum over all (u, i) of  c_ui * (p_ui - x_u . y_i)^2   +   regParam * ( sum_u |x_u|^2 + sum_i |y_i|^2 )
```

The problem is not convex in both vector sets at once, but it is a plain least-squares problem in one set when the other is fixed. ALS
therefore alternates: fix the items and solve every user independently, then fix the users and solve every item. Each half step is
embarrassingly parallel, which is why Spark MLlib can distribute it: user and item blocks are spread over the executors and exchanged once
per iteration. `rank` sets how many latent dimensions describe a taste; `regParam` keeps the vectors small to avoid fitting noise; `alpha`
sets how fast confidence grows with repeated interactions. The score of an unseen item is the dot product x_u . y_i; the Top-50 scores of
each user are the **candidates** that the serving layer re-ranks.

### 7.2 Training in this project

`batch/train_als.py` (evidence `evidence/eval/als-tuning-20261130T122844Z.json`):

- **Input:** `gold.implicit_feedback` of S10 October, with r_ui = 1 x views + 3 x carts + 5 x purchases (`config/ranking.json`,
  `als_interaction_weights`).
- **Time split:** train October 1-24, validation October 25-31; 1,846,109 train pairs, 55,184 validation users, 349,455 validation pairs known
  to train out of 527,667. The validation truth keeps only users and items known to train, and recommendations are not filtered for items the
  user already saw in train **[T15]**.
- **Grid** **[T16]**: rank {16, 32} x regParam {0.01, 0.1}, alpha 10, maxIter 10, implicit preferences, seed 42.

| rank | regParam | NDCG@10 | precision@10 | fit s |
|---|---|---|---|---|
| 16 | 0.01 | 0.09653176021909024 | 0.04326435198608293 | 76.9 |
| 16 | 0.1 | 0.09724266725765789 | 0.043084952160046396 | 74.7 |
| 32 | 0.01 | 0.10819741187949315 | 0.047183966367062916 | 89.2 |
| 32 | 0.1 | 0.10806394745614961 | 0.0470208756161206 | 87.8 |

*Table 6 - ALS validation grid (values at the full precision of `evidence/eval/als-tuning-20261130T122844Z.json`).*

The larger rank helps; regularisation barely matters at this size. **Chosen: rank 32, regParam 0.01**, refit on the whole of October; the
model and the index mappings are saved in HDFS; Top-50 candidates for the 196,779 S10 users with at least 3 interactions = 9,838,950 rows
(`als-tuning-20261130T122844Z.json`) **[T14]**. The reviewer's independent ALS loop picked the same winner **[T14]**. Total runtime 1357.1 s
(`als-tuning-20261130T122844Z.json`).

### 7.3 What ALS can and cannot do here

- **Top-50 ceiling.** Only 0.149 of the test targets are inside a user's ALS Top-50 at all (0.070 for points where the session moved to a new
  category), so no weighting of ALS scores can exceed that hit rate (`evidence/eval/EVAL_SUMMARY.md`, candidate-pool ceiling).
- **Small share of the final result.** ALS alone reaches test NDCG@10 0.0380; the chosen hybrid reaches 0.1120 but with an ALS weight of only
  0.10, and most of the lift comes from session intent plus category expansion (chapter 10) **[T19]**.

## 8. Speed layer: Kafka and Structured Streaming

### 8.1 Kafka - how it works in this system

Kafka stores events in **topics**; each topic is split into **partitions**, and each partition is an append-only log in which every message
gets an increasing **offset**. A producer chooses the partition by hashing the **message key**, so all messages with the same key land in the
same partition, in order. A consumer reads a partition from an offset it chooses and can re-read old offsets as long as the log retains them;
this replayability is what makes Kafka a buffer between producers and a stream processor that may be down or slow.

| Topic | Partitions | Message key | Producer | Consumer |
|---|---|---|---|---|
| `ecommerce.replay` | 6 | `user_key` | replay producer (`streaming/replay_producer.py`) over the November S10 export | stream query `session_intent_replay` |
| `ecommerce.live` | 3 | `user_key` | FastAPI `POST /events` | stream query `session_intent_live` |
| `ecommerce.dlq` | 1 | - | stream query `dlq` (invalid events of both topics) | inspection only |

*Table 7 - Kafka topics (`common/kafka_topics.py`; created only by the `kafka-init` Compose service with replication factor 1)* **[T12]**.

Design points:

- **Key = `user_key`** for both producers **[T5]**: all events of one user (or one anonymous session) go to one partition and are read in
  order, and the API and the replay producer agree on the key, so the same user cannot be split across partitions.
- **Two input topics, two queries** **[T12]**. Replayed events carry 2019 event times and browser clicks carry 2026 event times. In one query
  a single watermark would mix them: live events would push the watermark to 2026 and every replayed event would become "late". Separate
  topics and queries also mean that a replay backlog cannot delay live clicks.
- **Offsets live in the Spark checkpoint**, not in a Kafka consumer group: each micro-batch records the exact offset range it read
  (section 8.2). The service starts at the latest offsets for a new checkpoint; a micro-batch reads at most 200,000 offsets
  (`stream_max_offsets_per_trigger` in `common/config.py`).
- **The API producer** uses `acks="all"` and waits for the broker acknowledgement under one hard deadline of 2.3 s (2.0 s delivery timeout
  plus 0.3 s, `api/main.py`) **[T20]**; without an acknowledgement in time it answers 503 `KAFKA_UNAVAILABLE` (chapter 12).

### 8.2 Structured Streaming - how it works in this system

`src/adaptive_recommender/streaming/stream_events.py`, Compose service `spark-stream` (driver 3 GB) **[T12]**.

**Micro-batches.** Every 2 seconds (`stream_trigger`) the driver asks Kafka for the newest offsets, writes the planned offset range to the
**offset log** in the checkpoint directory on HDFS (a write-ahead step), runs the batch as an ordinary Spark job, lets the sink write, and
then writes a **commit log** entry. If the job dies between the two logs, the restart finds a planned batch without a commit and runs the same
offset range again. That is why the delivery is **at-least-once** to the sink, and why the sink must be idempotent.

**Pipeline of each intent query:**

1. parse the JSON value and validate it (schema, types, required keys, event time at most 5 s ahead of the server `ingest_time`); invalid
   events go to `ecommerce.dlq`;
2. watermark of **10 minutes** on `event_time`;
3. `dropDuplicatesWithinWatermark(event_id)`: an event id already seen is dropped, and the remembered ids are evicted once the watermark has
   passed them, so the dedup state stays bounded;
4. tumbling **30-minute windows** grouped by `(user_key, user_session, category_key)`; per window `raw_score` = sum of the session weights
   view 1, cart 4, remove_from_cart -3, purchase 5 (`config/ranking.json`), plus `event_count`, `last_event_time` and `max_ingest_time`;
5. output mode **update** (only the windows changed in this batch are emitted) and `foreachBatch` upsert into `session_intent_v2`.

**State store.** The running window aggregates and the dedup ids are kept in a RocksDB state store on the executors; a new version is
written to the checkpoint for every batch, so a restarted query resumes with the state of the last committed batch. State stays bounded
because closed windows are evicted: in the 10-minute replay run `20261201T054115Z` the state peaked at 179,687 rows and ended at 11,391
**[T3]**.

**Watermark and the window-end rule.** The watermark is the largest event time seen so far minus 10 minutes, computed at the end of a batch
and applied in the next one. A window is **closed** when its END is at or behind the watermark; then its final aggregate is kept in Cassandra,
its state is evicted, and later rows for that window are dropped. A row whose own event time is behind the watermark is still accepted if its
window is still open. Figure 6 shows the rule with illustrative times (not a measurement).

```text
 event time ->  10:00                         10:30                          11:00
                 |<----- window W1 [10:00, 10:30) ----->|<----- window W2 [10:30, 11:00) ----->|
 late events:                     a = 10:25                  b = 10:31
 both arrive in a batch after the largest event time seen has reached 10:35

 watermark 2 min : 10:35 - 2  = 10:33
     a: W1 ends 10:30 <= 10:33 -> W1 closed -> a DROPPED
     b: b itself is behind the watermark (10:31 < 10:33), but W2 ends 11:00 > 10:33 -> W2 open -> b ACCEPTED
 watermark 10 min: 10:35 - 10 = 10:25
     a: W1 ends 10:30 > 10:25 -> W1 open -> a ACCEPTED;   b: ACCEPTED
```

*Figure 6 - Window-end late-drop rule, illustrative timeline.*

The late-data benchmark B7 confirmed this rule (chapter 11): with 232 copies injected 7 minutes late, 42 were dropped at a 2-minute watermark
and 0 at 5 and 10 minutes; injected = accepted + dropped in every run (`evidence/benchmarks/SUMMARY.md`) **[T22]**. A rule based on the event's
own time would have predicted many more drops at 2 and 5 minutes.

**Delivery guarantee in practice.** At-least-once from the checkpoint plus an idempotent upsert on the Cassandra primary key
`((user_key, user_session), category_key, window_start)`: a replayed batch writes the same aggregate (restored from the state store) to the
same key again, so the final table is the same. In test R1 a kill after 3 batches and a restart from the same checkpoint gave a final table
equal to an independent ground truth: 161,740 expected rows = 161,740 actual, 0 missing, 0 extra, 0 mismatches (run `20261201T160755Z`)
**[T23]**. This is one kill point, not a proof of exactly-once.

**Latency definition.** `latency_ms = processed_time - max_ingest_time` per written window row: from the server ingest of the freshest event in
the row to the moment the row is written. Earlier events of the same micro-batch waited longer than this by less than one trigger interval
(`stream_events.py`, report note). End-to-end click-to-state numbers are quoted with the ranking configuration in use: 7.11 s with the
hypothesis configuration `2026-11-29-hypothesis` (e2e v2 run `20261201T062302Z`) **[T3]**, and 8.25 s with the chosen configuration
`2026-12-01-p6-validated` **[T19]**.

## 9. Serving and re-ranking

### 9.1 API endpoints

| Method | Path | Purpose | Status codes |
|---|---|---|---|
| GET | `/health` | Cassandra reachable and keyspace name | 200; 503 `STORAGE_UNAVAILABLE` |
| GET | `/products?limit=&category_key=` | product list for the UI catalogue (default 20): the globally most popular products, or with `category_key` the top products of that category in `category_popularity` rank order (an unknown key gives an empty list) | 200; 400 `INVALID_LIMIT`, `INVALID_CATEGORY_KEY`; 503 `STORAGE_UNAVAILABLE` |
| GET | `/categories?limit=` | the most popular categories (sum of October events of their products in `product_stats`, default 8) with a readable label; a `cid:` key is labelled "Category ...<last 4 digits>" | 200; 400 `INVALID_LIMIT`; 503 `STORAGE_UNAVAILABLE` |
| GET | `/categories?all=true` | every category key with rows in `category_popularity` (`__global__` excluded; 493 in the lake keyspace) for the UI category selector, sorted by group and label with the unnamed group last, each with `label` (readable path "Furniture › Living room › Sofa", or "Unnamed category …<last 4 digits>" for a `cid:` key), `group` (readable top-level segment, "Unnamed" for `cid:`), `product_count` and `event_count` (from `product_stats`); cached 600 s like the top list; `limit` is ignored | 200; 503 `STORAGE_UNAVAILABLE` |
| GET | `/personas` | the demo personas of the UI: `config/demo_personas.json` on the lake keyspace, the fixture users on the fixture keyspace | 200 |
| POST | `/events` | validate a click, stamp `ingest_time`, produce to `ecommerce.live` | 202 accepted; 400 `INVALID_JSON`; 422 `VALIDATION_FAILED`; 503 `KAFKA_UNAVAILABLE` |
| GET | `/users/{user_key}/intent?user_session=` | decayed category shares of the session | 200; 503 `STORAGE_UNAVAILABLE` |
| GET | `/recommendations/{user_key}?limit=&user_session=` | the ranked shelf with route, reasons, components and intent (default 10) | 200; 400 `INVALID_LIMIT`; 503 `STORAGE_UNAVAILABLE` |
| GET | `/metrics` | Prometheus text metrics (chapter 14) | 200 |

*Table 8 - FastAPI endpoints (`api/main.py`).*

The API is stateless: everything it needs is in Cassandra and the ranking configuration file, so any replica can answer any request and a
restarted API returns the same shelf (chapter 12, R5).

### 9.2 The scoring function

All ranking happens in `common/scoring.py`, which the API, the offline evaluation and the contract tests call; no other module combines the
weights **[T18]**. For a request with candidate set P (the user's ALS candidates plus expansion items) the steps are:

1. **Decay of session windows.** Each window row of the session has `raw_score` and `last_event_time`. With half-life h = 5 minutes, its
   decayed score is `raw_score * exp(-ln 2 * age / h)`, where age is the distance in minutes to the reference time (now for live sessions, the
   last event time for replayed ones). A window 5 minutes old counts half, 10 minutes old a quarter.
2. **Intent shares.** Per category c, s_c = max(0, sum of decayed scores) / (sum over categories of the same); the shares add up to 1.
3. **Candidate expansion.** The top 2 session categories with a share of at least 0.2 add their 20 most popular products from
   `category_popularity` (`expansion_top_categories`, `expansion_min_share`, `expansion_per_category` in `config/ranking.json`). This is how
   the shelf can show items outside the ALS Top-50.
4. **Normalisation.** ALS scores are min-max normalised over the request's candidates (expansion items have no ALS score and get 0);
   popularity is already in [0, 1]; brand affinity b is the user's share for the product's brand.
5. **Combination.** For product i of category c(i):

```text
  score(i) = w_als * als_norm(i) + w_intent * s_c(i) + w_pop * pop(i) + w_brand * b(i)
  chosen weights (config 2026-12-01-p6-validated): w_als = 0.10, w_intent = 0.65, w_pop = 0.20, w_brand = 0.05
```

6. **Order and reason.** Items are sorted by score (ties by product id); each item gets the reason of its largest weighted component
   ("long-term preference", "session intent", "popular", "brand affinity", or "session category popular" for an expansion item driven by
   intent). The UI shows these as badges.

The weights and the half-life were chosen on the validation split **[T18]** (`config/ranking.json`, validation NDCG@10 0.13137635669636485).

**Symbolic worked example.** Take a known user whose session has two windows, smartphones with raw score R1 updated just now and kettles with
raw score R2 updated 5 minutes ago. After decay the kettle window counts R2/2, so s_phone = R1 / (R1 + R2/2) and s_kettle = (R2/2) / (R1 + R2/2).
For an ALS candidate phone A with normalised ALS score a and popularity p_A, and a popular expansion phone B (no ALS score) with popularity
p_B, and no brand affinity:

```text
  score(A) = 0.10 * a + 0.65 * s_phone + 0.20 * p_A
  score(B) = 0.10 * 0 + 0.65 * s_phone + 0.20 * p_B
```

Both share the large intent term, so among phones the order is decided by 0.10 * a + 0.20 * p: ALS can lift a phone the user is likely to
like, but a much more popular phone can still win. A non-phone ALS candidate with a high a gets at most 0.10 from ALS and loses to any phone
once s_phone is large. This is the behaviour visible in the demo: after four smartphone clicks the shelf becomes smartphones (chapter 16).

### 9.3 Routes and fallbacks

| Route | When | Effective weights |
|---|---|---|
| `known_user` | the user has ALS candidates | as configured |
| `session_only` | no candidates, but the session has intent | w_als is removed and the other weights are scaled up by 1 / (1 - w_als), i.e. 0.65 / (1 - 0.10), 0.20 / (1 - 0.10), 0.05 / (1 - 0.10) |
| `global_popular` | no candidates and no intent | popularity only (popularity and brand in proportion if the user has brand shares), from the 200-row global list |

*Table 9 - Serving routes (`choose_route`, `effective_weights` in `common/scoring.py`).*

**45.6%** of November S10 sessions are cold (user without ALS candidates) and are served only by the session and popularity routes
(`evidence/eval/EVAL_SUMMARY.md`).

**category_shift** is a property of an evaluation point: the session prefix's dominant category differs from the user's October favourite
category (`evaluation/points.py`); 74.6% of all evaluation points (`evidence/eval/EVAL_SUMMARY.md`). It describes the session moving away from
the user's history, which is exactly the case the speed layer is for.

### 9.4 Kafka failure at the API

`POST /events` has one hard deadline of 2.3 s for creating the producer and sending **[T20]**. Before this deadline existed, test R4 measured 503
answers after 3.0-8.0 s; after it 2.32-2.33 s (`evidence/recovery/r4-kafka-outage-api-20261201T151415Z.json`) and 2.31 s in the reviewer's
probe **[T20]**. Recommendations keep working while Kafka is down because they only read Cassandra.

### 9.5 The web UI

| UI part | What it shows |
|---|---|
| Header | "Serving status" pill (Healthy / Warning), from `/health` every 30 s and after any failed or recovered shelf request |
| Session bar | persona selector (from `/personas`), session id, "New session" and "Refresh shelf" |
| Current session intent | dominant category and the category share bars of the session, event count, config version |
| Recommended for you | the shelf: product cards with route pill, rank changes and reason badges; card title "<Brand> <category leaf> #<id>" (e.g. "Generic Sofa #17200570"), or "<Brand> product #<id>" / "Product #<id>" for a product of an unnamed `cid:` category; subtitle the readable category path or "Unnamed category …<last 4 digits>" |
| Why this changed | normalised score components of the top item (ALS, intent, popularity, brand) |
| Explore products | one searchable category selector (type to filter) with every category from `/categories?all=true`, grouped by top-level group A-Z, the unnamed categories last, full labels and product counts; catalogue cards of the selected category (`/products?category_key=`, same title and subtitle rules as the shelf) with View / Add to cart buttons; the scenario buttons "Explore smartphones" and "Explore audio" set the selector |
| Live session timeline | every event with its fate: "accepted by Kafka · waiting for the stream", "updated in X s", or the failure code |

*Table 10 - Parts of the React page (`web/src/App.jsx`).*

**Personas.** The persona selector offers five real REES46 users and one cold-start user **[T32]**. They were chosen by a deterministic,
read-only script (`scripts/select_personas.py`) from the pinned Gold run `20261130T085535Z` and ALS run `20261130T122844Z`: persona 1 is
`251924925`, the user of the recorded demo steps; the other four are, for each of the four largest top-level category groups not yet used, the
smallest `user_id` whose favourite category has a readable `category_code`, with at least 10 October events and ALS candidates in Cassandra
(`evidence/commands/select-personas-20261207T064148Z.txt`):

| Persona | Favourite category | October events | ALS candidates |
|---|---|---|---|
| 251924925 · kitchen hob | `appliances.kitchen.hob` | 10 | 50 |
| 244951053 · smartphone | `electronics.smartphone` | 15 | 50 |
| 301823874 · notebook | `computers.notebook` | 12 | 50 |
| 447867972 · shoes keds | `apparel.shoes.keds` | 31 | 50 |
| 394300322 · living room sofa | `furniture.living_room.sofa` | 26 | 50 |
| anonymous · Cold start | none | - | - |

*Table 11 - Demo personas (`config/demo_personas.json`, `evidence/commands/select-personas-20261207T064148Z.txt`).*

Through the running API each dataset persona gets the route `known_user` and a different top 5; `anonymous` gets `global_popular` (same
evidence file). When a persona is selected, or "New session" is clicked, the category selector is set to the persona's favourite category
and the catalogue shows that category; without a favourite (anonymous) it shows smartphones. A raw `cid:<id>` key is never displayed: the
same helper in `web/src/App.jsx` builds every card title, subtitle, selector label, intent label and timeline entry **[T33]**.

After an accepted click the page polls `/recommendations` every 1 s for at most 15 s and stops when the session intent is newer than the
click's server `ingest_time`; requests give up after 8 s (`/recommendations`) and 5 s (`/health`) so a dead API shows an error instead of a
spinner (`web/src/App.jsx`).

## 10. Evaluation

### 10.1 Protocol

Next-event prediction **[T18]**: for each event of an S10 November session of an October-warm user (a user with ALS candidates) with at least 2
events, the system ranks products using only the earlier events of the session (the *prefix*) and is scored on whether the actual next product
(the *target*) appears in its Top-10. Validation = sessions starting November 1-7 (28,343 points), test = November 8-30 (110,471 points);
95% bootstrap confidence intervals over sessions (`evidence/eval/EVAL_SUMMARY.md`).

Points and sizes (`evidence/eval/EVAL_SUMMARY.md`): eligible warm sessions 477,166, of which 29,833 were drawn by a hash rule; 138,814
prediction points from 6,408 validation and 23,425 test sessions; 118 points were trimmed because the prefix would have contained an event of
the same second as the target, and 32 points have an empty prefix. A leakage assertion checked all 138,814 points and found 0 prefix events
not strictly before the target.

The weights were chosen on validation only from a frozen 72-configuration grid; the test split was scored exactly twice (chosen and hypothesis
configuration, `evidence/eval/test-runs.json`).

### 10.2 Metrics

With one relevant item per point at rank r (r = infinity if absent):

```text
  HitRate@K = 1 if r <= K else 0
  NDCG@K    = 1 / log2(r + 1) if r <= K else 0        (the ideal DCG of a single relevant item is 1)
```

By the formula a hit at rank 1 gives NDCG 1 and a hit at rank 3 gives 0.5: NDCG rewards putting the target near the top, HitRate only
counts whether it is on the shelf (`src/adaptive_recommender/evaluation/metrics.py`). Both are averaged over points; the bootstrap resamples
whole sessions because points of one session are not independent.

### 10.3 Results

| System | NDCG@10 [95% CI] | HitRate@10 [95% CI] |
|---|---|---|
| popularity | 0.0257 [0.0245, 0.0269] | 0.0519 [0.0491, 0.0547] |
| ALS only | 0.0380 [0.0363, 0.0396] | 0.0702 [0.0673, 0.0726] |
| ALS + session (chosen configuration) | 0.0547 [0.0525, 0.0567] | 0.0937 [0.0905, 0.0969] |
| popularity + session (chosen configuration) | 0.0987 [0.0964, 0.1010] | 0.1838 [0.1804, 0.1874] |
| **ALS + session + expansion, chosen `2026-12-01-p6-validated`** | **0.1120 [0.1092, 0.1147]** | **0.2037 [0.1997, 0.2084]** |
| ALS + session + expansion, hypothesis `2026-11-29-hypothesis` | 0.0722 [0.0698, 0.0742] | 0.1521 [0.1482, 0.1561] |

*Table 12 - Test split, all points (`evidence/eval/EVAL_SUMMARY.md`).*

| System | in-pool share of targets, all | category_shift | same_category |
|---|---|---|---|
| ALS | 0.149 | 0.070 | 0.411 |
| ALS + session + expansion | 0.349 | 0.312 | 0.474 |
| popularity | 0.218 | 0.161 | 0.404 |
| popularity + session | 0.389 | 0.358 | 0.491 |

*Table 13 - Candidate-pool ceiling on test, chosen configuration: no weighting of a pool can exceed its in-pool share as HitRate
(`evidence/eval/EVAL_SUMMARY.md`).*

### 10.4 What the results mean

- **Where the lift comes from** **[T19]**. The gain over popularity + session is real but modest (0.1120 vs 0.0987, confidence intervals do not
  overlap). ALS alone is far below; its candidate pool caps the hit rate at 0.149, and the chosen weights give ALS only 0.10. Most of the lift
  comes from **session intent plus category expansion**, which raises the pool ceiling from 0.149 to 0.349 (Table 13). ALS helps where the
  session stays in the user's usual category: same_category NDCG@10 ALS 0.1144 vs popularity 0.0513 (`evidence/eval/EVAL_SUMMARY.md`).
- **Product trade-off** **[T19]**. With the validated weights the demo persona's live shelf flips from 1 to 10 of 10 smartphones after 4 clicks,
  and a known user's baseline rank 1 is explained by popularity (0.20 > ALS 0.10). The offline optimum favours **strong short-term
  adaptation and weak long-term personalisation**, because the next-event target mostly stays in the session's category. These numbers do
  not show long-term personalisation quality and are not claimed to.
- **Time to adapt.** In category_shift test sessions with at least 6 events, the chosen hybrid has 3 of its Top-10 in the session's dominant
  category within 5 events in 91.9% of sessions, against 8.6% for ALS only (`evidence/eval/EVAL_SUMMARY.md`).
- **Coverage.** The chosen hybrid recommends 5571 distinct items at K = 10 on test (coverage 0.0481) against 10 for popularity and 1080 for ALS
  alone (`evidence/eval/EVAL_SUMMARY.md`): session awareness also spreads the shelf over more of the catalogue.
- **Latency numbers and configurations.** Streaming latency numbers measured before the weights were chosen used the hypothesis
  configuration; they are always quoted with their configuration version (chapter 8) **[T19]**.
- **Limits of the claim.** Results hold for S10, October-warm users and next-event prediction; nothing is claimed for cold users (45.6% of
  sessions); the chosen configuration is a boundary optimum of a small grid (`evidence/eval/EVAL_SUMMARY.md`).

## 11. Benchmarks

Protocol (`evidence/benchmarks/SUMMARY.md`): a fixed workload, one factor changed per benchmark, 1 warm-up + 5 measured repetitions for batch
queries, median and spread; Kafka and Cassandra were stopped during batch benchmarks so they did not compete for memory.

### 11.1 B1 - storage format and partition pruning

| Query | Format | Median s | Input MiB | Files scanned | Tasks |
|---|---|---|---|---|---|
| Q1 (7 October days) | raw CSV on HDFS | 19.50 | 5,408.6 | 1 | 44 |
| Q1 | flat Parquet | 3.74 | 395.1 | 32 | 34 |
| Q1 | Iceberg, `days(event_time)` | 1.56 | 74.0 | 56 (skipped 174) | 46 |
| Q2 (`sample_bucket = 0`) | flat Parquet | 2.54 | 266.7 | 32 | 34 |
| Q2 | Iceberg, `days(event_time)` | 0.47 | 22.9 | 33 (skipped 197) | 17 |

*Table 14 - B1 results (`evidence/benchmarks/SUMMARY.md`).*

The ordering follows from the storage mechanisms of chapter 5: CSV must be read and parsed completely; the flat Parquet copy reads only the
needed columns but must open every file; Iceberg removes whole files from the plan using its manifests before any data is read.

### 11.2 B2 - join strategies

A **broadcast hash join** copies the smaller table to every executor and joins each partition of the large table locally, with no shuffle of
the large side. A **sort-merge join** shuffles both sides by the join key and merges them in key order; it works for any size but moves both
tables over the network. **Adaptive query execution (AQE)** picks the strategy at run time from the real size of the shuffled data.

| Dimension joined to S10 October Silver | Requested | Executed | Median s | Shuffle read MiB |
|---|---|---|---|---|
| `small_product_stats` | broadcast hint | BroadcastHashJoin | 2.10 | 2.8 |
| `small_product_stats` | sort-merge | SortMergeJoin | 2.53 | 36.5 |
| `small_product_stats` | AQE | BroadcastHashJoin | 1.69 | 2.8 |
| `large_user_profiles` | broadcast hint | BroadcastHashJoin | 1.63 | 0.1 |
| `large_user_profiles` | sort-merge | SortMergeJoin | 2.11 | 34.9 |
| `large_user_profiles` | AQE | BroadcastHashJoin | 1.52 | 0.1 |
| `xlarge_user_agg_full_october` | broadcast hint | BroadcastHashJoin | 3.02 | 0.5 |
| `xlarge_user_agg_full_october` | sort-merge | SortMergeJoin | 3.21 | 67.8 |
| `xlarge_user_agg_full_october` | AQE | SortMergeJoin | 3.46 | 67.8 |

*Table 15 - B2 results (`evidence/benchmarks/SUMMARY.md`; the executed strategy is read from the physical plan after each run).*

Broadcasting is faster whenever the dimension fits, because it avoids the shuffle that dominates the sort-merge runs. For the 3,022,290-row
dimension AQE chose sort-merge and was slightly slower than the forced broadcast. **The planned "inappropriate broadcast" case was not
reproduced:** broadcasting a 3M-row / 46 MB dimension did not fail on a 4 GB driver **[T21]**. A failure would need a dimension closer to the
driver memory, which this dataset does not have.

### 11.3 B3 - caching

| Storage level | First action s | Later 2 actions s | Cycle median s | Memory MiB | Disk MiB |
|---|---|---|---|---|---|
| none | 1.33 | 3.26 | 4.47 | 0.0 | 0.0 |
| `cache()` | 2.64 | 1.29 | 4.01 | 59.9 | 0.0 |
| `MEMORY_AND_DISK` | 2.58 | 1.21 | 3.96 | 28.8 | 0.0 |
| `DISK_ONLY` | 2.57 | 1.25 | 3.89 | 0.0 | 28.8 |

*Table 16 - B3 results, persist + 3 actions (`evidence/benchmarks/SUMMARY.md`).*

Caching costs time on the first action (the data is materialised) and pays it back on later actions. `cache()` holds 59.9 MiB and
`MEMORY_AND_DISK` 28.8 MiB for the same 30 partitions because in PySpark `StorageLevel.MEMORY_AND_DISK` is the serialized level, while
`DataFrame.cache()` stores deserialized objects **[T21]**. Serialized storage is about half the memory here at almost no time cost; on a
memory-bound machine it is the better default.

### 11.4 B5 - streaming throughput and latency

| Target rate/s | Achieved producer rate/s | Consumed rows/s | p50 ms | p95 ms | p99 ms | Batch p95 ms | Host free MB before / min / after |
|---|---|---|---|---|---|---|---|
| 1,000 | 949.90 | 1,006.40 | 4,768.40 | 8,984.20 | 9,626.60 | 9,486.40 | 1,755 / 1,521 / 2,271 |
| 2,500 | 2,398.60 | 2,533.20 | 5,568.50 | 10,537.90 | 11,505.50 | 11,719.50 | 4,001 / 1,431 / 2,690 |

*Table 17 - B5 results; each row is one run of 180 s cut into three 60 s windows (`evidence/benchmarks/SUMMARY.md`).*

![B5 latency and throughput vs rate](../../evidence/benchmarks/b5/rate-vs-latency.png)

*Figure 7 - B5: event-to-state latency percentiles (left) and produced / consumed / capacity rows per second (right) at 1,000 and 2,500
events/s; no point saturated (`evidence/benchmarks/b5/rate-vs-latency.png`).*

- **Latency is bound by the micro-batch duration**, not by the input rate: batch p95 9,486.40 ms at 1k and 11,719.50 ms at 2.5k against a 2 s
  trigger **[T22]**. Each micro-batch finishes long after the next trigger is due, so an event waits for the batch in progress and then for
  its own; latency tracks batch duration, which grows only moderately with the rate (Figure 7, left).
- **Spread between runs.** Three independent 2,500 events/s runs (fresh checkpoint and fresh Kafka each) gave p95 10,537.90 / 10,236.10 /
  10,853.70 ms, stdev 252.16 ms. The three 60 s windows of one run are labelled windows, not independent repetitions **[T22]**.
- **Live clicks under load.** During the 2,500 events/s replay, three clicks sent through the real API (fixture keyspace) reached the state
  in 5.46 / 3.18 / 3.74 s (`evidence/benchmarks/SUMMARY.md`): browser traffic on its own topic and query is not stuck behind the replay.
- **Where the sweep stops.** Only 1,000 and 2,500 events/s were measured: the 16 GB host ran out of memory at 5k (the attempt was aborted at
  939 MB host free) **[T22]**. The capacity bound comes from the replay run `20261201T054115Z` (offered 5k events/s, sustained about 4.5k
  events/s, lag peak 224,313) **[T22]**. The sweep does not locate the saturation rate.

### 11.5 B7 - watermark and late events

| Watermark | Late injected | Late dropped | Late accepted | Unaccounted | State rows max | p95 ms |
|---|---|---|---|---|---|---|
| 2 min | 232 | 42 | 190 | 0 | 1,673 | 8,619.00 |
| 5 min | 232 | 0 | 232 | 0 | 2,565 | 8,893.20 |
| 10 min | 232 | 0 | 232 | 0 | 3,371 | 9,765.90 |

*Table 18 - B7 results; one run per watermark (one producer worker, event time compressed 30x), 2% of events re-injected 7 minutes late
(`evidence/benchmarks/SUMMARY.md`).*

![B7 late events by watermark](../../evidence/benchmarks/b7/late-events.png)

*Figure 8 - B7: injected, dropped and accepted late events per watermark (`evidence/benchmarks/b7/late-events.png`).*

The drops follow the window-end rule of Figure 6, not the event's own time **[T22]**. The reviewer's prediction from that rule, for a
watermark lag of 0-3 min within a micro-batch, was 42 to 19 drops at 2 minutes, 19 to 0 at 5 minutes and 0 at 10 minutes; the measured
42 / 0 / 0 lies inside it **[T22]**. A longer watermark accepts more late data at the price of more state (1,673 vs 3,371 rows) and a longer
wait before a window is final. Single run per watermark, so no spread is claimed.

## 12. Fault tolerance

Each test injects one failure into a running system and compares the final state with an independent ground truth
(`evidence/recovery/`).

| Test | What was done | Result |
|---|---|---|
| R1 kill + restart stream | 500,000 events pre-loaded, `docker kill` after 3 batches, restart on the same checkpoint | final table equals the ground truth (161,740 rows, 0 missing / 0 extra / 0 mismatches); first batch 34.8 s and lag 0 after 118.5 s (owner re-run `20261201T160755Z`) **[T23]**; 32.3 s / 119.5 s in `r1-kill-restart-20261201T153820Z.json` |
| R2 duplicate replay | the same 50,000 events sent twice back to back, then again, then again after advancing the watermark | table equal to a single run (17,031 rows, event_count sum 50,000); after the watermark moved, 50,000 of 50,000 re-sent rows dropped as late (`r2-duplicate-replay-20261201T153336Z.json`) |
| R3 Cassandra outage | Cassandra stopped about 67 s during a 150,000-event replay | the query died on the first failed write and **the container restart policy** (`on-failure`) brought it back: 4 restarts; first batch 32.8 s after Cassandra was healthy; final state = ground truth, 48,554 rows (`r3-cassandra-outage-20261201T154442Z.json`) |
| R4 Kafka down at the API | `docker stop` Kafka, 5 POSTs | 5 of 5 answered 503 in 2.32-2.33 s after the deadline fix (3.0-8.0 s before it, `evidence/recovery/r4-before-fix/`); 202 again 4.5 s after Kafka started, API not restarted (`r4-kafka-outage-api-20261201T151415Z.json`) |
| R5 API killed | API container killed while a client polled | 6 of 23 polls failed, 200 again 5.0 s after the restart, identical recommendations (`r5-restart-api-20261201T151607Z.json`) |

*Table 19 - Failure tests.*

**Which mechanism each test exercises.** R1 is the checkpoint mechanism of section 8.2: offsets and state restored, the uncommitted batch run
again, the upsert making the repetition harmless. R2 is event-id deduplication within the watermark, and after the watermark has moved, the
window-end late drop. R3 shows that the stream job has no internal retry on a sink failure: the query fails, and recovery comes from the
container restart policy plus the checkpoint. R4 is the API deadline of section 9.4. R5 is statelessness of the API.

**Honest reading.** Each test has **one** failure point (one kill moment, one outage length): it shows the mechanism, it does not prove it
for every moment. R3 recovery relies on the container restart policy, not on retries inside the query. A POST that times out at the 2.3 s
deadline may still be delivered later by its worker thread **[T23]**: the client was told 503 and may retry, so an event can arrive twice; the
stream's `event_id` deduplication removes such duplicates only within the watermark.

## 13. Kubernetes deployment

`python scripts/tasks.py deploy-smoke` builds the images, creates a kind cluster (Kubernetes in Docker, one node), applies `deploy/k8s/` with
pinned image tags, waits for the rollout and checks the NodePorts **[T24]**. Kubernetes runs the containers as Deployments (desired replica
count, rolling replacement) behind Services (a stable virtual address and load balancing over the ready pods); a pod that dies is replaced by
the Deployment controller without operator action.

The owner's clean run `evidence/deploy/kind-smoke-20261202T012859Z.txt` passed: all 8 pods Ready, 0 restarts, health 200, recommendations
non-empty, event 202, web and web proxy 200; kind node 2.97 GiB of the VM; host free memory 4,527 / 1,252 / 1,222 MB **[T24]**. Deleting one
of the 2 API pods while a client polled every 0.5 s: 40 of 40 polls answered 200 and the replacement pod was Ready within 25 s **[T24]** - the
Service routed every request to the surviving pod.

**Scope.** Kubernetes runs the **serving layer only** - API (2 replicas), web (nginx), Cassandra (1 replica, 1 GB heap) and Kafka (one KRaft
broker) - on the small fixture data (`deploy/k8s/seed-data/`, keyspace `ecommerce_fixture`) **[T24]**. Spark batch and streaming stay on
Compose because of memory: the kind node alone took 2.97 GiB and host free memory fell to 1,222 MB, and the stream driver needs 3 GB more. In
the cluster a click therefore reaches Kafka but does not change the session intent. The base YAML files are untagged; `deploy-smoke` is the
supported path **[T24]**.

## 14. Monitoring

The API exposes `GET /metrics` in the Prometheus text format (`api/metrics.py`):

- request count and latency histogram per route template and status code;
- a counter of recommendation routes (known_user / session_only / global_popular);
- Kafka produce failures by reason (for example `timeout`).

A reviewer probe with Kafka stopped sent two POSTs: both answered 503 in 2.31 s, and the scrape showed
`api_kafka_produce_failures_total{reason="timeout"} 2` **[T20]**; a sample scrape is `evidence/metrics/api-metrics-sample-20261202T015020Z.txt`.
Any Prometheus-compatible scraper can read this endpoint **[T25]**. Stream health is read from the progress and lag JSON-lines files that
the stream job writes (`data/generated/metrics/`): per micro-batch the input rows, batch duration, watermark, state rows and rows dropped
by the watermark (`stream_progress/`), plus the Kafka lag per query (`stream_lag/`) and the latency rows of section 8.2 (`stream_latency/`).

## 15. Orchestration with Airflow

Airflow 2.9.3 (Compose profile `airflow`, never started by default) orchestrates the **batch layer only** **[T17]**; the streaming job is a
long-running service and needs no scheduler. The DAG of section 6.4 is thin, paused at creation, `catchup=False`, with one retry. The
demonstration run uses S10 and publishes into a scratch keyspace `ecommerce_airflow_demo`, never into `ecommerce`; the serving tables stayed
at 9,838,950 / 115,879 / 32,083 / 692,480 rows **[T17]**.

Airflow starts the jobs on the host Docker daemon through the mounted socket. A container started that way resolves bind mounts on the
host, not inside the Airflow container, so `--project-directory $HOST_PROJECT_DIR` is passed to make the `.:/app` mount point at the real
repository; this is proved by `evidence/airflow/mount-check-airflow-tasks-test-20261202.txt`. Owner run: 54 min 11 s, 11 of 11 tasks green
(Figures 4 and 5) **[T17]**.

## 16. Live demo

The demo script is `docs/report/DEMO.md`. The recorded run took place on 2026-12-07, 08:21:16-08:22:40 UTC, driven by a headless browser
in a 1280 px wide window (`evidence/screenshots/demo-run.json`) **[T26]** **[T32]** **[T33]**. Steps 1-8 use persona 251924925; before the
step-2 clicks "Electronics › Smartphone" is chosen in the category selector, so the catalogue shows smartphones. Steps 1b and 1c show the
selector and an unnamed category; step 9 switches to a second dataset persona.

| Step | Observed |
|---|---|
| 1 persona 251924925 (known user) | route Known user; long-term shelf; selector on the favourite "Appliances › Kitchen › Hob" (Figure 9) |
| 1b category selector | 493 categories in 14 groups, A-Z, unnamed last; 0 raw `cid:` labels, 0 truncated labels, 441 px wide in the 1280 px window; typing `sofa` leaves "Furniture › Living room › Sofa" (Figure 15) |
| 1c unnamed category …6355 | cards "Cordiant product #12703015", "Cordiant product #12703498", subtitle "Unnamed category …6355"; no `cid:` text on the page (Figure 16) |
| 2 four clicks on smartphones | "updated in 7.5 s" after the last click, 10,734 ms from the first; shelf re-ranked to smartphones (Figure 10) |
| 3 anonymous user | route Cold-start fallback (Figure 11) |
| 4 API killed (R5) | error state 10,165 ms and header Warning 10,170 ms after the kill (Figure 12) |
| 5 API restarted | health 200 after 3,394 ms, identical shelf (`demo-05-api-back.png`) |
| 6 Kafka stopped (R4) | 503 KAFKA_UNAVAILABLE 2,414 ms after the click (browser: API deadline plus round trip and render), shelf still visible (Figure 13) |
| 7 Kafka back | accepted in 252 ms, "updated in 4.4 s" (`demo-07-kafka-back.png`) |
| 8 `/metrics` | `api_kafka_produce_failures_total{reason="timeout"} 3.0` (`demo-08-metrics.png`) |
| 9 persona 394300322 (living room sofa), four clicks on sofas | selector on the favourite "Furniture › Living room › Sofa"; "updated in 6.5 s" after the last click, 9,746 ms from the first; top 5 from 3 sofas to 5 of 5 sofas, all "session intent" (Figure 14) |
| 9b "New session" after choosing smartphones | selector back on `furniture.living_room.sofa` (`demo-run.json` step `9b-new-session-resets-category`) |

*Table 20 - Demo steps and observed values (`evidence/screenshots/demo-run.json`).*

![Known-user shelf](../../evidence/screenshots/demo-01-shelf.png)

*Figure 9 - Step 1: known user 251924925, shelf from the long-term ALS candidates, route "Known user"
(`evidence/screenshots/demo-01-shelf.png`).*

![Shelf after four smartphone clicks](../../evidence/screenshots/demo-02-click-update.png)

*Figure 10 - Step 2: after four clicks on smartphones the session intent fills with smartphones and the shelf re-ranks, with "session intent"
and "session category popular" badges (`evidence/screenshots/demo-02-click-update.png`).*

![Cold-start fallback](../../evidence/screenshots/demo-03-fallback-anonymous.png)

*Figure 11 - Step 3: an anonymous user has no ALS candidates and gets the cold-start fallback route
(`evidence/screenshots/demo-03-fallback-anonymous.png`).*

![API killed](../../evidence/screenshots/demo-04-api-killed.png)

*Figure 12 - Step 4: the API container is killed; the page shows an error state and the header turns "Warning" instead of hanging
(`evidence/screenshots/demo-04-api-killed.png`).*

![Kafka down](../../evidence/screenshots/demo-06-kafka-down.png)

*Figure 13 - Step 6: Kafka is stopped; the click fails fast with 503 KAFKA_UNAVAILABLE while the shelf, read from Cassandra, stays visible
(`evidence/screenshots/demo-06-kafka-down.png`).*

![Second persona](../../evidence/screenshots/demo-09-other-persona.png)

*Figure 14 - Step 9: persona 394300322, whose favourite category is living room sofas; the catalogue opens on "Furniture › Living room ›
Sofa" and four clicks on sofas re-rank the shelf to five sofas (`evidence/screenshots/demo-09-other-persona.png`).*

![Category selector](../../evidence/screenshots/demo-01b-category-selector.png)

*Figure 15 - Step 1b: the open category selector, 493 categories grouped A-Z with product counts, type to filter
(`evidence/screenshots/demo-01b-category-selector.png`).*

![Unnamed category](../../evidence/screenshots/demo-01c-unnamed-category.png)

*Figure 16 - Step 1c: a category without `category_code` (`cid:2053013553559896355`): "Unnamed category …6355", cards "<Brand> product
#<id>" (`evidence/screenshots/demo-01c-unnamed-category.png`).*

The header shows the health of the serving path (API + Cassandra); event-intake failures appear per event in the timeline and in `/metrics`
**[T26]**.

## 17. Scope, assumptions and future work

### 17.1 Scope and assumptions

- **One machine.** Everything runs on one 16 GB Windows host with a Docker Desktop VM of 9.71 GB, with replication factor 1 in HDFS, Kafka and
  Cassandra. Host free memory came close to the 1,000 MB stop line several times: demo bring-up 1,087 MB, kind smoke test 1,222 MB, B5 2.5k run
  1,038 MB, and a 5k B5 run aborted at 939 MB **[T31]**.
- **Evaluation population.** Results hold for the S10 sample, October-warm users and the next-event target with binary relevance. 45.6% of
  sessions are cold; they are served by the session and popularity fallbacks and are not part of the evaluated points. The chosen weights are
  a boundary optimum of a small grid.
- **Training window.** ALS and popularity are trained on October only and evaluated under the November distribution shift **[T7]**.
- **Role of ALS.** In the chosen operating point ALS contributes a small share of the score; the shelf adapts strongly to the session
  **[T19]**; the ALS Top-50 contains 0.149 of the test targets.
- **Latency.** Seconds, bound by the micro-batch duration (B5); the replay query sustains about 4.5k events/s **[T3]** and the sweep covers
  1,000 and 2,500 events/s **[T22]**.
- **Delivery and failures.** At-least-once processing with an idempotent upsert gives the exact final state; each failure test covers one
  failure point, and R3 recovers through the container restart policy. A POST that times out can still be delivered later; duplicates are
  removed within the watermark **[T23]**.
- **Kubernetes.** The kind cluster deploys the serving layer on fixture data **[T24]**.
- **Airflow.** The DAG runs the static month 10 with the fixed sample S10 **[T17]**.

### 17.2 Future work

- Append streamed events to Bronze, so the batch layer also learns from live behaviour **[T27]**.
- A retention policy for the versioned Gold / ALS run ids (by age, with the pinned runs exempt) and Iceberg snapshot expiry.
- Evaluate cold users and long-term personalisation explicitly (for example with a next-session target) and search a larger weight grid.
- Parameterise the DAG by its logical date and process one new day per run.
- A multi-node deployment with replication factor 3, to measure quorum behaviour and node failures.

## 18. Lessons learned

- **Measure before claiming.** Behaviour under failure and load is only known after running the real system end to end; every claim in
  this report rests on such a run.
- **On one machine the host, not the engine, is the limit.** Memory stopped or shaped several runs **[T31]**; recording host free memory with
  an abort line kept partial evidence honest instead of producing wrong numbers.
- **Name what a repetition is.** Three windows of one streaming run are not three independent runs **[T22]**; the run-to-run spread needed
  separate runs.
- **Read the mechanism, not the expectation.** The B7 drops did not follow the event-time rule we expected; the window-end rule explained them
  **[T22]**.
- **Offline optimum vs product.** The best validated weights make the shelf follow the session almost completely; that is a product decision to
  state, not a hidden side effect **[T19]**.
- **Keep failed runs.** Every failed or superseded run is kept next to the valid one with a WHY.txt, so a reader can check what changed.

## 19. Conclusion

| Objective | Achieved | Evidence |
|---|---|---|
| O1 lakehouse with quality checks | yes: HDFS raw, Iceberg Bronze / Silver / Gold per run id, fail-closed gates 12/12, 18/18, 12/12 | chapters 5, 6 |
| O2 long-term model published to serving | yes: ALS rank 32 / regParam 0.01, 9,838,950 candidates in Cassandra | chapter 7 |
| O3 fault-tolerant stream | yes, at-least-once with idempotent upsert; exact final state after one kill (R1) | chapters 8, 12 |
| O4 merged ranking with fallbacks | yes: one scoring module, three routes, live UI | chapters 9, 16 |
| O5 offline evidence | yes for warm users on S10: NDCG@10 0.1120 vs 0.0987 vs 0.0380; not for cold users | chapter 10 |
| O6 engine benchmarks | yes: storage and pruning (B1), joins (B2), caching (B3), streaming at 1,000 and 2,500 events/s (B5), watermark (B7) | chapter 11 |
| O7 failure tests | yes, one failure point per component (R1-R5) | chapter 12 |
| O8 deploy, monitor, orchestrate | yes: kind deployment of the serving layer with self-healing, Prometheus metrics at the API, Airflow DAG for the batch chain | chapters 13-15 |

*Table 21 - Objectives and outcome.*

**Main findings.**

1. Session awareness is where the value is. On next-event prediction the session signal plus category expansion carries most of the gain;
   ALS alone is limited by its Top-50 pool (0.149 of targets) and helps mainly when the session stays in the user's usual category.
2. The storage layout decides batch cost. Iceberg's metadata let the planner skip 174 of the October files for a 7-day query, which made it
   faster than flat Parquet and an order of magnitude faster than CSV.
3. Micro-batch streaming gives seconds, not milliseconds. Event-to-state latency follows the micro-batch duration (batch p95 9,486.40 ms at 1k
   and 11,719.50 ms at 2.5k events/s), and a click reaches the shelf in about 4-9 s in the demo.
4. Correctness under failure comes from simple mechanisms combined: checkpointed offsets and state, deterministic event ids, and an
   idempotent upsert key. Late data is governed by window ends, not event times.
5. On a 16 GB laptop, memory is the binding constraint for every design and measurement decision.

**Future work** is listed in section 17.2.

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
python scripts/tasks.py eval --stage validation|grid|test [--test-label chosen|hypothesis]   # evaluation (test: each config once)
python scripts/tasks.py bench b1|b2|b3|b5|b7 && python scripts/tasks.py summarize-bench
python scripts/tasks.py recovery r1|r2|r3|r4|r5
python scripts/tasks.py deploy-smoke && python scripts/tasks.py deploy-down
python scripts/tasks.py airflow-up && python scripts/tasks.py airflow-run && python scripts/tasks.py airflow-down
python scripts/tasks.py test-unit
```

Demo: `docs/report/DEMO.md`. Jobs on the full data stop Kafka and Cassandra first to free memory **[T30]**.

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
| Demo | `docs/report/DEMO.md`, `evidence/screenshots/demo-run.json`, `evidence/screenshots/demo-0*.png`, personas `config/demo_personas.json` and `evidence/commands/select-personas-20261207T064148Z.txt`; earlier recordings in `evidence/screenshots/demo-attempt-*` (P12.6 recording: `demo-attempt-5-before-category-selector/`) |
| Decisions / reviews | `docs/decision-log.md` (decisions D-xx), `docs/implementation-plan-plan2.md` §11 (review rows REVIEW-*) |

## Appendix C - traceability

Tags in the text point to the review row in `docs/implementation-plan-plan2.md` §11 (REVIEW-...), the decision in `docs/decision-log.md`
(D-xx), or the carried-over issue id (Px-Cy / Px-Ny / task id) that backs the claim.

| Tag | Claim (chapter) | Source ids |
|---|---|---|
| T1 | Lambda architecture chosen; recommendations as the canonical Lambda example (3.1, 3.3) | D-01 |
| T2 | Iceberg with a Hadoop catalog (5.3) | D-02 |
| T3 | HDFS 111 blocks (43 + 68), fsck HEALTHY, checksums equal (2, 5.1); producer 26-29k/s vs stream about 4.5k/s, state 179,687 -> 11,391, e2e 7.11 s with the hypothesis config, run `20261201T054115Z` (2, 8.2, 17) | REVIEW-P2-1 (HDFS); REVIEW-P5-1 (stream) |
| T4 | 109,950,743 Silver rows, unique `event_id`, Bronze = Silver + invalid per file, Silver gate 12/12, Gold row counts (2, 6) | REVIEW-P3A |
| T5 | `category_key`, `user_key`, deterministic `event_id`, Kafka key = `user_key` (4.1, 8.1) | D-05, D-06, D-07, D-16, P4-C2 |
| T6 | Hash-based user samples S1 / S10 (4.1) | D-12 |
| T7 | November distribution shift (cart share) (4.1, 17) | P2-C3 |
| T9 | Versioned run ids; seed names one Gold and one ALS run; separate lake / fixture keyspaces (5.2, 5.4) | P3-T8, D-25 |
| T10 | Cassandra seed counts 9,838,950 / 115,879 / 32,083 / 692,480; global list 200 rows (5.4) | REVIEW-P4-1 |
| T11 | The API never writes session state; only the stream writes `session_intent_v2` (3.2) | D-08 |
| T12 | Stream design, topics and DLQ, one query per input topic (7, 8.1, 8.2) | D-09, D-15, D-28 |
| T13 | Spark instead of Flink; fail-closed quality gates (3.4, 6.2) | D-11 |
| T14 | Gold 18/18, ALS 12/12; broadcast and sort-merge joins in the plans; ALS winner confirmed by the reviewer; 9,838,950 candidates (6, 7.2) | REVIEW-P3-1 |
| T15 | ALS validation truth convention (7.2) | P3-C4 |
| T16 | Small ALS grid (7.2) | D-18 |
| T17 | Airflow owner run 54 min 11 s, 11/11 green, task times, scratch keyspace, serving tables unchanged, new run ids, logical-date answer (5.2, 6.4, 15) | REVIEW-P11-T2, D-36, P11-T2 |
| T18 | One scoring module; chosen weights; evaluation protocol (3.1, 9.2, 10.1) | D-10, D-30, D-13 |
| T19 | ALS share small; strong short-term vs weak long-term; latency quoted with config version; e2e 8.25 s with the chosen config; 10 of 10 smartphones after 4 clicks (7.3, 8.2, 10.4, 17, 18) | P6-C2, P6-C1, P6-C3, REVIEW-P6-1 |
| T20 | 2.3 s Kafka deadline at the API; reviewer probe 2.31 s and the metrics counter (8.1, 9.4, 14, 18) | D-34, REVIEW-P10-1 |
| T21 | No broadcast failure reproduced; serialized vs deserialized caching (11.2, 11.3) | REVIEW-P7A |
| T22 | B5 latency bound by batch duration; windows are not repetitions; sweep limited to 1k / 2.5k; capacity bound from the replay run; B7 window-end rule and the reviewer's prediction (8.2, 11.4, 11.5, 17, 18) | REVIEW-P7-1, P7-C1, D-32, D-33 |
| T23 | R1 owner re-run exact final state; late delivery of a timed-out POST (8.2, 12, 17) | REVIEW-P8-1, P8-C3 |
| T24 | kind smoke results, pod deletion 40 of 40, serving layer only, `deploy-smoke` as the supported path (13, 17) | REVIEW-P9-1, P9-C1, P9-N1, D-17, D-35 |
| T25 | Prometheus metrics at the API (14) | P10-T1, REVIEW-P10-1 |
| T26 | Demo run, UI timeout fix, header behaviour (16, 18) | REVIEW-P12.1, REVIEW-P12.1-polish |
| T27 | Streamed events not appended to Bronze (17) | P5-C3, P5-T7 |
| T28 | Iceberg vectorised reads disabled in every runtime (front matter) | P3A-C4 |
| T29 | No `remove_from_cart` events in REES46 (4.1) | D-23 |
| T30 | Full-data jobs stop Kafka and Cassandra first (Appendix A) | P2-C2 |
| T31 | Host free memory minima 1,087 / 1,222 / 1,038 / 939 MB (17, 18) | REVIEW-P12.1, REVIEW-P9-1, REVIEW-P7-1, D-33 |
| T32 | Demo personas, category picker and the demo re-recording (9.1, 9.5, 16) | §11 row "P12.6 READY FOR REVIEW", `evidence/commands/select-personas-20261207T064148Z.txt` |
| T33 | Category selector with every category, readable names for unnamed categories, demo re-recording (9.1, 9.5, 16) | §11 row "P12.7 READY FOR REVIEW", `evidence/screenshots/demo-run.json`, `evidence/logs/test-unit-20261207T081540Z.log` |
