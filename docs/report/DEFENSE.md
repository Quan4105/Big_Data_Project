# Defense guide

Numbers come from the files named next to them (the same sources as `docs/report/REPORT.md`; review ids such as REVIEW-P6-1 or D-30 are
explained in REPORT.md Appendix C). Mechanism explanations to fall back on: REPORT.md chapters 5 (HDFS, Iceberg, Cassandra), 7.1 (ALS),
8 (Kafka, micro-batches, checkpoint, watermark with Figure 6), 9.2 (scoring formula), 10.2 (metrics). Live demo: `docs/report/DEMO.md`; if a demo step
fails, use the fallback table at the end of DEMO.md ("If a step fails during the defense") and show the matching `evidence/screenshots/demo-0*.png`.

## Slide outline (10-12 slides, 15-20 min including the demo)

| # | Slide | Speaker note (one line) |
|---|---|---|
| 1 | Title: adaptive session-aware recommendations on REES46 | One shelf that follows both the user's history and what they click right now. |
| 2 | Problem and the 5 Vs | 109,950,743 events in two raw files (`docs/dataset.md`, REVIEW-P3A); a third of the category paths missing; duplicates; no remove_from_cart. |
| 3 | Architecture (Lambda) | Batch = Spark + Iceberg on HDFS, speed = Kafka + Structured Streaming, serving = Cassandra + FastAPI, merged in one scoring module (D-01, D-10). |
| 4 | Storage | Iceberg Bronze/Silver/Gold per run_id; partition pruning: 1.56 s vs 3.74 s flat Parquet vs 19.50 s CSV (B1, `evidence/benchmarks/SUMMARY.md`). |
| 5 | Batch pipeline + quality gates + Airflow | Fail-closed gates between layers; the DAG ran green in 54 min 11 s (REVIEW-P11-T2). |
| 6 | ALS | rank 32 / reg 0.01 chosen on an October time split; Top-50 for 196,779 users (`evidence/eval/als-tuning-20261130T122844Z.json`). |
| 7 | Streaming | 30-min windows, 10-min watermark, dedup by event_id, at-least-once + idempotent upsert; late rows dropped only when their window has closed (B7). |
| 8 | Serving and fallbacks | known_user / session_only / global_popular; 45.6% of sessions are cold (`evidence/eval/EVAL_SUMMARY.md`); Kafka down = 503 in 2.3 s (D-34). |
| 9 | Evaluation | NDCG@10 0.1120 vs 0.0987 vs ALS-only 0.0380; the lift is session intent + expansion; strong short-term, weak long-term (P6-C1/C2). |
| 10 | Benchmarks + fault tolerance | Latency bound by micro-batch duration (batch p95 9,486.40 ms at 1k and 11,719.50 ms at 2.5k vs a 2 s trigger, B5); R1 exact final state after a kill (one kill point). |
| 11 | Live demo (DEMO.md, 8 steps + optional steps 1b/1c/9) | Persona 251924925 shelf -> (optional: open the category selector, 493 categories A-Z; an unnamed category shows "Cordiant product #12703015") -> choose Electronics › Smartphone, 4 smartphone clicks -> shelf changes ("updated in 7.5 s" in the 2026-12-07 08:21 UTC recording) -> cold user -> kill API -> stop Kafka -> /metrics -> optional: persona 394300322 (living room sofa), 4 sofa clicks, shelf becomes 5 of 5 sofas ("updated in 6.5 s"). Personas are 5 real REES46 users picked by `scripts/select_personas.py`. |
| 12 | Kubernetes, scope, future work | kind deploys the serving layer with self-healing; one 16 GB machine; Bronze stream landing and a retention policy as next steps (REPORT.md chapter 17). |

## Likely examiner questions

**Why Lambda and not Kappa?**
The long-term model is ALS over a whole month with a time-split validation, a batch job over 42,448,764 October rows (`docs/dataset.md`);
the speed layer only keeps 30-minute windows. Replaying a month through the stream to retrain ALS buys nothing. Recommendations are the course's
canonical Lambda example (D-01). The two code paths share the key/category rules and the scoring module (D-10), which limits the usual Lambda cost.

**Why Spark Structured Streaming and not Flink?**
One engine for batch and stream: same image, same transformations, state in RocksDB with checkpoints in HDFS (D-11). The price is micro-batch
latency: B5 p95 8,984.20 ms at 1,000 events/s and 10,537.90 ms at 2,500 events/s, with batch p95 9,486.40 / 11,719.50 ms against a 2 s
trigger (`evidence/benchmarks/SUMMARY.md`). For a shelf a person looks at, seconds are enough; for sub-second needs Flink would be the choice.

**Why ALS?**
Implicit feedback (views / carts / purchases) with sparse interactions (median 4 October events per user, `docs/dataset.md`) is the case ALS
with implicit preferences is made for, and Spark MLlib runs it in the same batch layer. Grid of 4 points, rank 32 / reg 0.01 won on validation
(NDCG@10 0.10819741187949315, `evidence/eval/als-tuning-20261130T122844Z.json`); the reviewer's own loop picked the same winner (REVIEW-P3-1).
Honest limit: ALS alone gives test NDCG@10 0.0380 and its Top-50 contains only 0.149 of test targets (`evidence/eval/EVAL_SUMMARY.md`).

**How do you handle cold start?**
Three routes in `common/scoring.py`: known_user (ALS candidates), session_only (no candidates but session intent: popular items of the session's
categories), global_popular (200-row global list, REVIEW-P4-1). 45.6% of November S10 sessions are cold (`evidence/eval/EVAL_SUMMARY.md`);
they are not in the evaluated point set, so no quality number is claimed for them. Demo step 3 shows the fallback route.

**How fast does a click change the shelf?**
Demo (2026-12-07 08:21 UTC recording): "updated in 7.5 s" after the last of 4 clicks, 10,734 ms from the first; step 9 with a second
persona "updated in 6.5 s", 9,746 ms from the first click (`evidence/screenshots/demo-run.json`). e2e v2: 7.11 s with the
hypothesis config (REVIEW-P5-1) and 8.25 s with the chosen config (REVIEW-P6-1). Live clicks sent through the real API to the fixture keyspace
during a 2,500 events/s replay (run `20261201T134219Z`): 5.46 / 3.18 / 3.74 s click -> state (`evidence/benchmarks/SUMMARY.md`, B5). The bound is
the micro-batch duration, not the network.

**Why is it at-least-once and not exactly-once?**
After a crash Spark re-reads the micro-batch that was not committed in the checkpoint. The sink is an upsert on the Cassandra primary key
`((user_key, user_session), category_key, window_start)` with the aggregate restored from the state store, so a replayed batch writes the same
rows again. R1: kill after 3 batches, restart from the checkpoint, final table equal to an independent ground truth (161,740 rows, 0 missing /
0 extra / 0 mismatches, REVIEW-P8-1). That is one kill point, not a proof.

**What happens to state after the watermark passes?**
Windows whose end is behind the watermark are finalised and their state is evicted; rows for those windows are dropped as late. State stays
bounded: peak 179,687 rows, 11,391 at the end of the 10-minute replay (REVIEW-P5-1). B7: of 232 rows 7 minutes late, 42 dropped at a 2-minute
watermark, 0 at 5 and 10 minutes - a row is dropped only when its 30-minute window has closed (`evidence/benchmarks/SUMMARY.md`, REVIEW-P7-1).

**Where do the demo personas come from?**
`scripts/select_personas.py` (read-only, deterministic): persona 1 is 251924925 (the recorded steps); the other four are, per top-level
category group, the smallest `user_id` with a readable favourite category, at least 10 October events and ALS candidates in Cassandra
(`evidence/commands/select-personas-20261207T064148Z.txt`). Note: 251924925's favourite category is `appliances.kitchen.hob`, not
smartphones; step 2 deliberately clicks a category it did not prefer in October, which is why the shelf change is visible.

**Why do some products say "Unnamed category …6355"?**
About a third of REES46 products have no `category_code`, only a numeric `category_id`; the pipeline keys them as `cid:<id>` (D-05) so
they still count in the session intent. The UI never shows that raw key: the category selector (`GET /categories?all=true`, 493
categories: 126 named, 367 unnamed, listed last) and the cards call them "Unnamed category …<last 4 digits>", and their products
"<Brand> product #<id>" (demo step 1c: "Cordiant product #12703015"). Six pairs of unnamed categories share the same last 4 digits; their
full key is in the entry's tooltip and the product count differs.

**What happens when Kafka dies?**
`POST /events` answers 503 KAFKA_UNAVAILABLE within the 2.3 s deadline (2.32-2.33 s, `evidence/recovery/r4-kafka-outage-api-20261201T151415Z.json`;
demo 2,414 ms measured in the browser, 2026-12-07 08:21 UTC recording: the browser time includes the HTTP round trip and the render on
top of the server-side 2.3 s deadline, so it is always a little above the 2.32-2.33 s measured at the API); recommendations keep working because they read Cassandra; after Kafka restarts the next event is accepted without restarting
the API (4.5 s in R4). Before the D-34 fix the 503 took 3.0-8.0 s. Limit (P8-C3): a timed-out POST can still be delivered later.

**What happens when the API dies?**
Clients see errors (R5: 6 of 23 polls failed), the API is stateless, so after the restart the same recommendations come back
(`evidence/recovery/r5-restart-api-20261201T151607Z.json`). In Kubernetes with 2 replicas, deleting a pod cost 0 failed polls of 40 (REVIEW-P9-1).

**What happens when Spark streaming dies?**
R1: killed and restarted on the same checkpoint: first batch 34.8 s after the restart, lag 0 after 118.5 s, exact final state (REVIEW-P8-1).
If Cassandra dies (R3), the query fails on the first write and the container restart policy brings it back (4 restarts); the final state equals
the ground truth (`evidence/recovery/r3-cassandra-outage-20261201T154442Z.json`). Recovery comes from the restart policy, not from retries
inside the query.

**Why does Kubernetes run only the serving layer?**
The host has 16 GB and the Docker VM 9.71 GB; the kind node alone used 2.97 GiB and host free memory fell to 1,222 MB (REVIEW-P9-1). A Spark
driver for the stream needs 3 GB more. So Spark batch and streaming stay on Compose (D-17), and kind shows the deployable serving layer: API (2
replicas), web, Cassandra, Kafka with fixture data, plus self-healing (40 of 40 polls OK while a pod was deleted).

**Why Airflow (and why only for batch)?**
The batch layer is a chain of dependent jobs with quality gates between them; Airflow gives scheduling, retries, a visible run history and per-task
logs. The DAG is thin: each task calls a repository module, the skip and gate logic stays in the modules. Streaming is a long-running job and needs
no scheduler. Owner run: 54 min 11 s, 11 of 11 green (REVIEW-P11-T2). The month and sample are fixed because the dataset is static; a real
deployment would use the logical date.

**Why Iceberg on a Hadoop catalog?**
Iceberg gives snapshots, partition pruning (B1) and safe re-runs per month or run_id; the Hadoop catalog needs no extra service and fits the
memory budget (REPORT.md 5.3).

**What are the data limits?**
October-only training under a November distribution shift (cart share 2.183% vs 4.487%, `docs/dataset.md`); no remove_from_cart events; S10
sample for models and evaluation; FULL Gold not run (P3-C5); next-event binary relevance only; the chosen weights are a boundary optimum of a small
grid (`evidence/eval/EVAL_SUMMARY.md`).

**Is this real personalisation?**
Partly. With the chosen weights (ALS 0.10, intent 0.65) the shelf adapts strongly to the session - 10 of 10 smartphones after 4 clicks - and a
known user's baseline rank 1 is explained by popularity (REVIEW-P6-1). The offline numbers support short-term adaptation, not long-term
personalisation (P6-C1).

## If asked about what is not in the report

Short prepared answers (these items are deliberately not described in REPORT.md):

- **Trino / an SQL engine over Iceberg?** Trino cannot use the Iceberg Hadoop catalog; it needs a REST or JDBC catalog for both Spark and Trino,
  i.e. one more always-running service (D-36, REVIEW-P11-T2). The analytical queries of the project (Gold, evaluation, benchmarks) run in Spark SQL.
- **Grafana / a Prometheus server?** The API already exposes Prometheus metrics at `/metrics` (REPORT.md chapter 14); a Prometheus server and
  Grafana are a deployment add-on that scrapes that endpoint. They were left out to stay within the memory budget of the 16 GB machine
  (P10-T2/T3, D-18).
- **Great Expectations / dbt?** The fail-closed Spark quality gates cover the same checks (row counts, nulls, key uniqueness, ranges,
  reconciliation) and block the next layer when they fail (REPORT.md 6.2; P11-T3, D-36).
- **Skew or scaling benchmarks?** Everything runs on one machine, so there is no second node to scale to and no realistic cluster to measure
  skew on (B4/B6, D-18).
- **Was it reproduced on a second machine?** Reproducibility was shown on the reference machine: a fresh-cluster `deploy-smoke` after a
  restart, unattended replays of `web/scripts/demo-run.mjs`, and the commands of REPORT.md Appendix A. The second-machine rehearsal was cut by
  the owner (§11 "P12.4 CUT").
- **Why not exactly-once?** At-least-once from the checkpoint plus an idempotent upsert on the Cassandra primary key gives the same final state:
  R1 161,740 = 161,740 rows after a kill (REVIEW-P8-1). Exactly-once end to end would need a transactional sink, which Cassandra is not.
- **What about cold users?** 45.6% of November S10 sessions are cold (`evidence/eval/EVAL_SUMMARY.md`); they get the session_only or
  global_popular route (demo step 3). They are not in the evaluated point set, so no quality number is claimed for them.

## Demo fallback

If anything fails during the live demo, follow `docs/report/DEMO.md`, section "If a step fails during the defense": it names the screenshot to show
for each step (`evidence/screenshots/demo-01-shelf.png` ... `demo-08-metrics.png`) and the command to recover. Airflow is shown only through its
screenshots (`evidence/airflow/grid_green_manual_02122026.png`, `evidence/airflow/graph.png`), never live.
