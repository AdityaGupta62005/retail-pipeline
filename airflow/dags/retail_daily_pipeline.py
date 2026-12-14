"""Daily retail pipeline: load the day's orders -> validate -> dbt build (models + tests)."""
import os
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

sys.path.insert(0, "/opt/airflow/generator")  # mounted from ./generator
import daily_load  # noqa: E402

ORDERS_PER_DAY = int(os.getenv("ORDERS_PER_DAY", "600"))

DBT_BIN = "/home/airflow/dbt_venv/bin/dbt"
DBT_ARGS = "--project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt"


def _load(ds, ds_nodash, **_):
    n = daily_load.load_day(ds, ds_nodash, ORDERS_PER_DAY)
    print(f"Loaded {n} rows into raw.orders for {ds}")


def _validate(ds, ds_nodash, **_):
    daily_load.validate_day(ds, ds_nodash)


with DAG(
    dag_id="retail_daily_pipeline",
    description="Load daily orders into raw, run data quality checks, then dbt build",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    default_args={"owner": "aditya", "retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["retail", "etl"],
) as dag:
    load_orders = PythonOperator(task_id="load_daily_orders", python_callable=_load)
    validate_orders = PythonOperator(task_id="validate_raw_orders", python_callable=_validate)

    # `dbt build` = seed + run models + run tests, in dependency order. A failing test fails the task.
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=f"{DBT_BIN} build {DBT_ARGS}",
        append_env=True,
        env={"DBT_TARGET_PATH": "/tmp/dbt_target", "DBT_LOG_PATH": "/tmp/dbt_logs"},
    )

    load_orders >> validate_orders >> dbt_build
