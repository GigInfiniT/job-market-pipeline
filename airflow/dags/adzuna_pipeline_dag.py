from datetime import datetime, timedelta, timezone
from hashlib import sha256

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator


# Python interpreter inside the isolated Adzuna virtual environment.
PYTHON = "/home/airflow/adzuna-venv/bin/python"
WORKDIR = "/app"


def safe_run_id(value: str) -> str:
    """Generate a filesystem-safe, deterministic identifier from an Airflow run ID."""
    if not value:
        raise ValueError("Run ID cannot be empty.")

    return sha256(value.encode("utf-8")).hexdigest()


# Shared identifier for all three tasks in a DAG run.
RUN_ID = "{{ dag_run.run_id | safe_run_id }}"

default_args = {
    "owner": "ugo",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5)
}
with DAG(
    dag_id="adzuna_job_market_pipeline",
    description="Extract, transform, and load Adzuna job-market data into PostgreSQL",
    default_args=default_args,
    start_date=datetime(2026, 10, 27, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["adzuna", "etl"],
    user_defined_filters={"safe_run_id": safe_run_id},
) as dag:

    extract = BashOperator(
        task_id="extract",
        bash_command=(
            f"{PYTHON} -m job_market_pipeline.main "
            f"extract --run-id '{RUN_ID}'"
        ),
        cwd=WORKDIR
    )

    transform = BashOperator(
        task_id="transform",
        bash_command=(
            f"{PYTHON} -m job_market_pipeline.main "
            f"transform --run-id '{RUN_ID}'"
        ),
        cwd=WORKDIR
    )

    load = BashOperator(
        task_id="load",
        bash_command=(
            f"{PYTHON} -m job_market_pipeline.main "
            f"load --run-id '{RUN_ID}'"
        ),
        cwd=WORKDIR
    )

    extract >> transform >> load