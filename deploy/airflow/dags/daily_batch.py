"""P11-T2 (D-36): `daily_batch` - the batch pipeline as an Airflow DAG.

mount_check -> sensor (raw input present) -> bronze -> quality(bronze) -> silver -> quality(silver) -> gold -> quality(gold)
-> train_als -> quality(als) -> publish

Thin orchestrator: the task list and the commands are in `daily_batch_spec.py` (plain data, unit tested); each command calls an existing
repository entry point in the `spark-runner` container. Paused at creation, `catchup=False`, one retry; the demo run is triggered manually
(S10 only, a scratch Cassandra keyspace, new Gold / ALS run ids).
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.sensors.bash import BashSensor

from daily_batch_spec import TASKS

default_args = {"owner": "adaptive-recommender", "retries": 1, "retry_delay": timedelta(minutes=2)}

with DAG(
    dag_id="daily_batch",
    description="Bronze -> Silver -> Gold -> ALS -> publish on S10 (repo entry points via docker compose run spark-runner)",
    start_date=datetime(2026, 12, 2),  # today: no past interval, so unpausing does not start an unwanted scheduled run
    schedule="@daily",
    catchup=False,
    is_paused_upon_creation=True,
    max_active_runs=1,
    default_args=default_args,
    tags=["adaptive-recommender", "p11-t2"],
) as dag:
    previous = None
    for task_id, kind, command in TASKS:
        if kind == "sensor":
            task = BashSensor(task_id=task_id, bash_command=command, mode="poke", poke_interval=15, timeout=180, retries=0)
        else:
            task = BashOperator(task_id=task_id, bash_command=command, execution_timeout=timedelta(hours=2))
        if previous is not None:
            previous >> task
        previous = task
