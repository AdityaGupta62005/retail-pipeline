"""Near-real-time refresh: rebuild dbt models every 15 minutes so streamed orders reach the marts.
Starts paused; switch it on in the Airflow UI while the Kafka producer/consumer are running."""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

DBT_BIN = "/home/airflow/dbt_venv/bin/dbt"
DBT_ARGS = "--project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt"

with DAG(
    dag_id="retail_stream_refresh",
    description="dbt build every 15 minutes for streamed orders",
    start_date=datetime(2026, 12, 1),
    schedule="*/15 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args={"owner": "aditya", "retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["retail", "streaming"],
) as dag:
    BashOperator(
        task_id="dbt_build",
        bash_command=f"{DBT_BIN} build {DBT_ARGS}",
        append_env=True,
        env={"DBT_TARGET_PATH": "/tmp/dbt_target", "DBT_LOG_PATH": "/tmp/dbt_logs"},
    )
