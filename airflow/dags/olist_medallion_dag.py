from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.bash import BashOperator


PIPELINE_STEPS = (
    "schemas",
    "bronze",
    "silver",
    "gold",
    "quality",
    "views",
)


with DAG(
    dag_id="olist_medallion",
    description="Olist medallion batch pipeline",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule="0 2 * * *",
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "olist",
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["olist", "medallion", "postgres"],
) as dag:
    previous_task = None

    for step in PIPELINE_STEPS:
        task = BashOperator(
            task_id=step,
            bash_command=f"cd /app && python run_pipeline.py --step {step}",
        )

        if previous_task is not None:
            previous_task >> task

        previous_task = task
