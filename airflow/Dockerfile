FROM apache/airflow:2.10.4

# dbt lives in its own virtualenv so its dependencies cannot clash with Airflow's.
RUN python -m venv /home/airflow/dbt_venv \
 && /home/airflow/dbt_venv/bin/pip install --no-cache-dir dbt-core==1.8.9 dbt-postgres==1.8.2
