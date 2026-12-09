# Adaptive Session-Aware Product Recommendation System

This repository contains a university Big Data and Storage project.

Start with:

1. [Approved Design](docs/designs/adaptive-session-aware-recommender.md): goals, architecture, constraints, and decisions.
2. [Plan1A Implementation Plan](docs/implementation-plan-plan1a.md): implementation waves, contracts, commands, tests, and acceptance gates.

## Run the full pipeline on a new machine

The steps below rebuild everything from the raw REES46 CSVs on a fresh Windows machine with the `scripts/tasks.py` runner (the commands of
`docs/report/REPORT.md` Appendix A). Run them from the repository root in PowerShell.

### 1. Requirements

| Item | Notes |
|---|---|
| Git, Python 3.11, Node.js LTS | `python scripts/tasks.py check` lists what it finds |
| Java 17 (Temurin) | only needed to run Spark outside the containers |
| Docker Desktop (WSL2 backend) | give WSL at least 10 GB of memory: `C:\Users\<user>\.wslconfig` with `memory=10GB`, `processors=6`, `swap=4GB` |
| Disk | at least 45 GB free (the two raw CSVs alone are about 14.7 GB) |
| RAM | 16 GB host memory; less makes the full-data jobs unlikely to fit |

The Hadoop image is amd64 only; Apple silicon has to emulate it and is much slower.

### 2. Code and data

```powershell
git clone https://github.com/Quan4105/Big_Data_Project.git
cd Big_Data_Project
cd web; npm ci; cd ..
```

- Download `2019-Oct.csv` and `2019-Nov.csv` from the Kaggle dataset
  [mkechinov/ecommerce-behavior-data-from-multi-category-store](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store)
  into `data/raw/` (git-ignored; never commit it). Attribution: see `docs/dataset.md`.
- A `.env` file is optional (defaults apply); copy `.env.example` to `.env` only to change settings. Never commit `.env`.

### 3. Infrastructure and fixture check

```powershell
python scripts/tasks.py check          # tool versions, free ports 9092/9042/8020/9870/8000
python scripts/tasks.py build          # build the spark-runner image
python scripts/tasks.py up             # HDFS, Kafka, Cassandra (and their init jobs)
python scripts/tasks.py e2e-fixture    # small end-to-end run on the fixture; must pass before the real data
```

### 4. Batch on the real data (run in order, each step must finish first)

```powershell
python scripts/tasks.py hdfs-put-raw                 # raw CSVs -> hdfs://namenode:8020/raw/rees46/
python scripts/tasks.py profile                      # dataset profile -> evidence/dataset/
python scripts/tasks.py bronze                       # CSV -> lake.bronze (refuses a reload)
python scripts/tasks.py silver --month 10
python scripts/tasks.py silver --month 11
python scripts/tasks.py gold --sample S10            # prints the gold run_id
python scripts/tasks.py train-als --gold-run-id <gold run_id>     # prints the ALS run_id
python scripts/tasks.py up                           # full-data jobs stop Kafka/Cassandra to free memory
python scripts/tasks.py seed-cassandra --gold-run-id <gold run_id> --als-run-id <als run_id>
```

The run ids are in the last log lines of `gold` and `train-als` and in `evidence/batch/`. The batch part takes several hours on a 16 GB laptop.

### 5. Streaming, API and demo

```powershell
python scripts/tasks.py export-replay      # November S10 replay files
python scripts/tasks.py e2e --passes 1     # stream -> Cassandra -> API check on the lake data
```

Then start the demo with the one-line command in section 0 of [docs/report/DEMO.md](docs/report/DEMO.md) (stream on the `lake` keyspace,
API container `p12-api`, Vite) and open http://localhost:5173. The demo personas in `config/demo_personas.json` are dataset users, so they work
as long as the same Kaggle files were loaded.

Stop the demo:

```powershell
docker rm -f p12-api
python scripts/tasks.py stream-stop
python scripts/tasks.py down
```

and stop the Vite process (Ctrl+C in its window).

### 6. Optional

| Purpose | Command |
|---|---|
| Evaluation | `python scripts/tasks.py eval --stage validation\|grid\|test` |
| Benchmarks | `python scripts/tasks.py bench b1\|b2\|b3\|b5\|b7`, then `summarize-bench` |
| Recovery tests | `python scripts/tasks.py recovery r1\|r2\|r3\|r4\|r5` |
| Airflow | `airflow-up`, `airflow-run`, `airflow-down` (see "Airflow DAG" below) |
| Kubernetes (kind) | `deploy-smoke`, `deploy-down` (see "Kubernetes" below) |
| Unit tests | `python scripts/tasks.py test-unit` |

**Never run `python scripts/tasks.py down -v`**: it deletes the HDFS and Cassandra volumes, and the whole batch has to be rebuilt.

## Project status

**Complete.** All phases of [Plan 2](docs/implementation-plan-plan2.md) (P0-P12) are implemented and accepted, on the full REES46 data
(109,950,743 events, October and November 2019). The full write-up is [docs/report/REPORT.md](docs/report/REPORT.md); every number below is
copied from it and from the evidence file it names. Design decisions are in [docs/decision-log.md](docs/decision-log.md).

| Area | What is built | Evidence / where |
|---|---|---|
| Lakehouse (batch layer) | Raw CSVs in HDFS, Apache Iceberg tables Bronze -> Silver -> Gold with Spark, fail-closed quality gates | `src/adaptive_recommender/batch/`, `evidence/batch/` |
| Long-term preferences | Implicit-feedback ALS, Top-50 candidates per user | `evidence/eval/als-tuning-*.json` |
| Speed layer | Kafka + Spark Structured Streaming: 30-minute session-intent windows, 10-minute watermark, dedup, DLQ, Cassandra sink | `src/adaptive_recommender/streaming/`, `evidence/commands/e2e-v2-*.json` |
| Serving | Cassandra state, FastAPI with one shared scoring function (ALS 0.10 / session intent 0.65 / popularity 0.20 / brand 0.05), cold-start fallbacks | `api/`, `src/adaptive_recommender/common/scoring.py`, `config/ranking.json` |
| Evaluation | Held-out November sessions: NDCG@10 0.1120 for the chosen config vs 0.0987 popularity + session and 0.0380 ALS alone | `evidence/eval/EVAL_SUMMARY.md` |
| Benchmarks | B1 storage format and pruning, B2 joins, B3 cache/persist, B5 streaming throughput and latency, B7 late events | `evidence/benchmarks/SUMMARY.md` |
| Fault tolerance | R1-R5: stream kill/restart, duplicate replay, Cassandra outage, Kafka down at the API, API killed | `evidence/recovery/` |
| Kubernetes | kind smoke deployment of the serving layer (API, web, Cassandra, Kafka) | `deploy/k8s/`, `evidence/deploy/` |
| Monitoring | Prometheus-format API metrics | `evidence/metrics/api-metrics-sample-*.txt` |
| Orchestration | Airflow DAG for the daily batch | `deploy/airflow/dags/daily_batch.py`, `evidence/airflow/` |
| Live demo | React/Vite page: 5 dataset personas + 1 cold-start user, all-category selector, shelf changes a few seconds after a click | `web/`, [docs/report/DEMO.md](docs/report/DEMO.md), `evidence/screenshots/` |

Scope limits (details in chapter 17 of the report): everything ran on one Windows machine with 16 GB RAM; Spark stays on Docker Compose and
Kubernetes runs the serving layer only; end-to-end latency is seconds, bounded by the micro-batch duration.

## Architecture in one paragraph

October history goes through the Spark batch and ALS into recommendation candidates in Cassandra. November replay and live browser clicks go
through Kafka and Structured Streaming into session-intent state in Cassandra. The API merges both at request time and the web demo shows the
re-ranked shelf.

## Local setup and runbook

The `make` targets below are the original fixture workflow (11-row sample in `data/sample/`). For the real data use `scripts/tasks.py` as
described in "Run the full pipeline on a new machine" above. Install Java 17 and Python 3.11, then run `make install` once to create
`.venv` and install pinned dependencies.

### Verification & Batch Workflow
1. `make check` - verify code style and git cleanliness
2. `make sample-fixture` - validate deterministic sample data
3. `make test-unit` - run unit and API contract tests
4. `make batch-sample` - execute local Spark batch pipeline (generate Silver Parquet and Gold ALS candidates)

### Streaming & Infrastructure Workflow (Gate G2)
5. `make up` - start Kafka (KRaft mode on `localhost:9092`) and Cassandra (`localhost:9042`) containers
6. `make seed-cassandra` - initialize Cassandra tables and seed with Gold candidates and product stats
7. `make replay-sample RATE=50` - replay events into Kafka topic `ecommerce.replay`
8. `make stream-sample` - execute Spark Structured Streaming job (aggregates session intent to Cassandra and routes bad records to DLQ)
9. `make e2e-sample` - execute complete end-to-end verification (asserts live rank elevation, DLQ routing, and records evidence)

### Serving & Web Demo UI
10. `make api-run` - launch FastAPI development server on port 8000
11. `make ui-build` - build React/Vite production bundle
12. `make ui-dev` - launch Vite development server on port 5173
13. `make down` - stop Docker containers

### API (Plan 2 section 3.5)

| Endpoint | Behaviour |
|---|---|
| `GET /health` | Storage health (Cassandra keyspace or Parquet fixture data). |
| `GET /products?limit=` | Globally most popular products (precomputed Top-200 list in Cassandra `category_popularity`, partition `__global__`). |
| `POST /events` | The server sets `ingest_time` (a client value is ignored); `event_time` may be at most 5 s ahead of the server clock (else `422 VALIDATION_FAILED`). The event is produced to Kafka and the API waits up to 2 s for the broker acknowledgement: `202 {status, event_id, ingest_time, topic, partition, offset}`. Kafka unavailable or no acknowledgement: `503 KAFKA_UNAVAILABLE`. **No Cassandra write**: the stream job is the only writer of `session_intent_v2`. |
| `GET /recommendations/{user_key}?user_session=&limit=` | Shared scoring (`src/adaptive_recommender/common/scoring.py`, Plan 2 section 3.6). Items carry `score`, `score_components` (normalized `als`, `session_intent`, `popularity`, `brand`) and `reason`; the response carries `route` (`known_user`, `session_only`, `global_popular`), `intent_updated_at` (max `processed_time` of the session rows or `null`), `intent_shares` and `config_version`. |
| `GET /users/{user_key}/intent?user_session=` | Decayed, normalized category shares of the session plus `intent_updated_at` and `config_version`. |

Errors keep one shape: `{code, message, fix, recovery, request_id}` (plus `errors` for validation failures). Lake data lives in Cassandra keyspace `ecommerce`; the fixture path uses `ecommerce_fixture` (D-25, `CASSANDRA_KEYSPACE`).

The `Makefile` defaults (`.venv/bin/python`, Homebrew `JAVA_HOME`) come from macOS; on Windows override `PYTHON` and `JAVA_HOME` or use
`scripts/tasks.py`.

## Airflow DAG (optional, P11-T2)

`deploy/airflow/dags/daily_batch.py` orchestrates the batch pipeline on **S10**: `mount_check -> sensor (raw input present) -> bronze -> quality(bronze) -> silver -> quality(silver) -> gold -> quality(gold) -> train_als -> quality(als) -> publish`. It is a thin orchestrator: each task runs an existing module in the `spark-runner` container (`docker compose run`), and the skip / gate logic lives in those modules (`--skip-if-loaded`, `--skip-if-current`, `quality --layer ...`). The demo run reuses the existing Bronze and Silver (nothing is reloaded), builds a new Gold and ALS run and publishes to a **scratch Cassandra keyspace** `ecommerce_airflow_demo`, never to `ecommerce`.

```bash
python scripts/tasks.py airflow-up      # build + start Airflow (compose profile `airflow`, never started by default); UI http://localhost:8085, admin / admin (local demo only)
python scripts/tasks.py airflow-check   # DAG import check -> evidence/airflow/
python scripts/tasks.py airflow-run     # one manual run (unpauses, triggers, follows, collects logs and timings; about an hour)
python scripts/tasks.py airflow-down    # stop Airflow only (no -v)
```

`@daily` fires at 00:00 UTC = **07:00 Vietnam time**, and only while Airflow is running and the DAG is unpaused; the DAG is paused at creation, `airflow-run` pauses it again when the run ends, and `airflow-down` stops the scheduler, so nothing runs unattended. `airflow-up` removes stale pid files of the persistent `airflow-home` volume at start (otherwise the webserver can exit with "Already running on PID ..."). The recorded owner run is in `evidence/airflow/run-manual__2026-12-02T02-51-45_00-00/` (Grid and Graph screenshots: `evidence/airflow/grid_green_manual_02122026.png`, `graph.png`).

Needs about 6 GB of free host memory on top of the running stack. Airflow starts jobs on the host Docker daemon through the mounted socket, so the project path is passed as `HOST_PROJECT_DIR` (the Docker Desktop path of the folder, set by `airflow-up`); `mount_check` proves that the Spark container sees the real repository files.

## How to run the demo

`docs/report/DEMO.md` has the 8-10 minute demo: start commands, the click sequence, the expected and observed result of every step (persona shelf,
clicks -> shelf change, cold-start fallback, API killed, Kafka down) with screenshots in `evidence/screenshots/demo-0*.png`, and what to show if a
step fails. `cd web && node scripts/demo-run.mjs` replays it unattended in a headless browser.

## Kubernetes (kind) smoke deployment

`python scripts/tasks.py deploy-smoke` is the supported way to deploy to Kubernetes: it builds the images, tags them with the git sha, creates the
kind cluster and applies a generated overlay that pins those tags. The base YAMLs in `deploy/k8s/` are untagged (`adaptive-rec/api`,
`adaptive-rec/web`), so a plain `kubectl apply -k deploy/k8s` is not a supported path. `tasks.py deploy-down` deletes the cluster. Kubernetes runs
the serving layer only (API, web, Cassandra, Kafka on fixture data); Spark stays on Compose (D-17).
