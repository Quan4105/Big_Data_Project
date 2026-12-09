"""P11-T2: the task list of the `daily_batch` DAG as plain data (no Airflow import, so unit tests can read it).

Thin orchestrator (D-36): every task only calls an existing entry point of the repository inside the `spark-runner` container
(`python -m adaptive_recommender.batch...`). The skip / refuse / gate logic lives in those modules (`--skip-if-loaded`,
`--skip-if-current`, `quality --layer ...`), never here.

The Airflow container talks to the HOST Docker daemon through the mounted socket. A `.:/app` bind mount in docker-compose.yml is
resolved by the compose client: with `--project-directory $HOST_PROJECT_DIR` (the path of the project as the Docker VM sees it, e.g.
`/run/desktop/mnt/host/d/.bigdata/Codebase`) it becomes a host path, not a path inside the Airflow container. The compose file itself is read
from `/opt/project` (the repository mounted read-only into the Airflow container).
"""

from __future__ import annotations

COMPOSE = ('docker compose -p codebase --project-directory "$HOST_PROJECT_DIR" -f /opt/project/docker-compose.yml '
           'run --rm --no-deps -T')
SPARK_ENV = "-e SPARK_DRIVER_MEMORY=4g -e SPARK_SHUFFLE_PARTITIONS=64"
SCRATCH_KEYSPACE = "ecommerce_airflow_demo"  # never `ecommerce` (serving) and never the fixture keyspace

# Airflow templates: the Gold run id is the DAG run's logical date, the ALS run id one second later (both in the repository's run id format)
GOLD_ID = "{{ logical_date.strftime('%Y%m%dT%H%M%SZ') }}"
ALS_ID = "{{ (logical_date + macros.timedelta(seconds=1)).strftime('%Y%m%dT%H%M%SZ') }}"


def runner(module: str, *args: str, env: str = SPARK_ENV) -> str:
    return f"{COMPOSE} {env} spark-runner python -m adaptive_recommender.batch.{module} " + " ".join(args)


MOUNT_CHECK = (
    "set -e; "
    "A=$(sha256sum /opt/project/config/ranking.json | cut -d' ' -f1); "
    f"B=$({COMPOSE} spark-runner sha256sum config/ranking.json | cut -d' ' -f1); "
    'echo "airflow container sees config/ranking.json sha256=$A"; echo "spark-runner (host bind mount) sees   sha256=$B"; '
    'test "$A" = "$B"; '
    f'{COMPOSE} spark-runner sh -c "mkdir -p data/generated/airflow && echo written-by-spark-runner-{{{{ run_id }}}} > data/generated/airflow/mount-check.txt"; '
    "cat /opt/project/data/generated/airflow/mount-check.txt; "
    f'{COMPOSE} spark-runner sh -c "ls data/generated/replay/S10 | head -3; git rev-parse --short HEAD || true"'
)

SENSOR = (
    'curl -sf "http://namenode:9870/webhdfs/v1/raw/rees46/2019-Oct.csv?op=GETFILESTATUS" | grep -q FileStatus '
    "&& test -d /opt/project/data/generated/replay/S10 && echo raw October CSV in HDFS and S10 replay export present"
)

# (task_id, kind, command). kind: bash | sensor. Order = dependency chain (a straight line).
TASKS: list[tuple[str, str, str]] = [
    ("mount_check", "bash", MOUNT_CHECK),
    ("sensor_raw_input", "sensor", SENSOR),
    ("bronze", "bash", runner("build_bronze", "--month 10", "--skip-if-loaded", f"--run-id {GOLD_ID}")),
    ("quality_bronze", "bash", runner("quality", "--layer bronze", f"--run-id {GOLD_ID}")),
    ("silver", "bash", runner("build_silver", "--month 10", "--skip-if-current", f"--run-id {GOLD_ID}")),
    ("quality_silver", "bash", runner("quality", "--layer silver", "--run-id current", "--month 10")),
    ("gold", "bash", runner("build_gold", "--sample S10", f"--run-id {GOLD_ID}")),
    ("quality_gold", "bash", runner("quality", "--layer gold", f"--run-id {GOLD_ID}")),
    ("train_als", "bash", runner("train_als", f"--gold-run-id {GOLD_ID}", f"--run-id {ALS_ID}")),
    ("quality_als", "bash", runner("quality", "--layer als", f"--run-id {ALS_ID}")),
    ("publish", "bash", runner("publish_serving", f"--gold-run-id {GOLD_ID}", f"--als-run-id {ALS_ID}", "--create-schema",
                               "--only recommendation_candidates product_stats",
                               env=f"{SPARK_ENV} -e CASSANDRA_KEYSPACE={SCRATCH_KEYSPACE}")),
]
