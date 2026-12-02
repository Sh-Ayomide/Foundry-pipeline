from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator


def get_schedule() -> str | None:
    mode = os.getenv("PIPELINE_SCHEDULE", "daily").strip().lower()
    if mode == "hourly":
        return os.getenv("PIPELINE_HOURLY_CRON", "0 * * * *")
    if mode == "manual":
        return None
    return os.getenv("PIPELINE_DAILY_CRON", "0 6 * * *")


default_args = {
    "owner": "foundry-pipe",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="foundry_pipe_pipeline",
    description="Ingest raw data, transform with dbt, and run quality checks.",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=get_schedule(),
    catchup=False,
    max_active_runs=1,
    tags=["foundry-pipe", "batch"],
) as dag:
    ingest = BashOperator(
        task_id="ingest_sources",
        bash_command="cd /opt/airflow && python -m ingestion.run",
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            "cd /opt/airflow/dbt && "
            "dbt build --profiles-dir /opt/airflow/dbt --project-dir /opt/airflow/dbt"
        ),
    )

    ingest >> dbt_build
