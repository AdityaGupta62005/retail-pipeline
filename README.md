# Retail Sales & Incentive Analytics Pipeline

An end-to-end data engineering and analytics project: simulated retail transactions flow through
**Kafka** and batch loads into **PostgreSQL**, are validated and orchestrated by **Airflow**, modelled into a
star schema with **dbt**, and reported in **Power BI**. Everything runs locally with Docker Compose.

The data problems are deliberate: duplicate deliveries, zero-revenue "completed" orders, missing employee IDs
and returns are injected so the pipeline has real issues to detect, quarantine and reconcile.

## Architecture

```mermaid
flowchart LR
    GEN["Order generator<br/>(Python)"] -->|"batch load"| RAW[("PostgreSQL<br/>raw schema")]
    PROD["Kafka producer"] --> T1[("topic: retail.orders")]
    T1 --> CONS["Consumer<br/>validate + batch insert"]
    CONS --> RAW
    CONS -.->|"bad messages"| DLQ[("topic: retail.orders.dlq")]
    AF["Airflow<br/>daily load + quality checks"] -->|"load + validate"| RAW
    AF -->|"dbt build"| DBT["dbt<br/>staging to marts"]
    RAW --> DBT
    DBT --> MARTS[("PostgreSQL<br/>marts: star schema")]
    MARTS --> PBI["Power BI dashboard"]
```

## Tech stack
| Area | Tools |
|---|---|
| Ingestion | Python, Apache Kafka (KRaft), confluent-kafka |
| Storage | PostgreSQL 16 (raw / staging / marts layers) |
| Orchestration | Apache Airflow 2.10 |
| Transformation and testing | dbt-core 1.8 (models, seeds, tests) |
| Reporting | Power BI (analytics), Streamlit (live view) |
| Packaging | Docker Compose |

## How the data flows
1. **Raw**: orders arrive as-is from batch loads, the daily Airflow task, or the Kafka consumer. No constraints,
   so bad data is caught by validation instead of being rejected silently.
2. **Validate**: the daily DAG checks row count, zero-revenue %, null-employee % and duplicate %, logs each
   result to `staging.dq_log`, and fails the task when a threshold is breached.
3. **Staging**: `stg_orders` removes duplicate deliveries by `order_id` and adds quality flags.
4. **Marts**: a star schema (`fact_sales`, `dim_store`, `dim_employee`, `dim_product`) plus
   `store_monthly_performance` and `employee_monthly_incentive`.
5. **Report**: Power BI reads the marts (see `docs/powerbi_guide.md`).

## Live orders view
A small Streamlit app shows orders as they arrive: orders per minute, net sales by region, KPIs
(returns, zero-revenue orders, duplicate deliveries) and the latest orders with data-quality flags.
It reads `raw.orders`, so rows show up as soon as the Kafka consumer writes them.
```bash
pip install -r dashboard/requirements.txt
streamlit run dashboard/live_orders.py        # http://localhost:8501
```

## Design decisions
- **At-least-once streaming.** The consumer commits Kafka offsets only after the Postgres write succeeds.
  A crash in between re-delivers messages, and dbt deduplicates by `order_id`.
- **Dead-letter topic.** Malformed messages (invalid JSON, missing fields, bad types) go to `retail.orders.dlq`
  so one bad message never blocks the stream.
- **Quarantine, not delete.** Zero-revenue "completed" orders move to `fact_excluded_orders` with a reason, so they
  cannot inflate bill counts and nothing disappears silently.
- **Reconciliation test.** A dbt test asserts that `fact_sales` plus the excluded orders equals total staged net sales.
- **Policy as data.** Incentive rates by role live in `dbt/seeds/incentive_policy.csv`. The policy is simulated.
- **Idempotent loads.** Re-running a day in Airflow deletes and reloads that day's rows.

## Results (from my local run)
Run `sql/checks/results_summary.sql` and paste your numbers here.

| Metric | Value |
|---|---|
| Raw order rows | _fill in_ |
| Duplicate rows removed | _fill in_ |
| Zero-revenue orders quarantined | _fill in_ |
| Orders streamed through Kafka | _fill in_ |
| dbt models / tests | 11 models, 45 tests passing |

## Screenshots
Add images to `docs/images/` and link them here:
`airflow_dag.png`, `kafka_stream.png`, `live_orders.png` (or a short GIF), `dashboard_overview.png`, `incentives.png`, `data_quality.png`.

## Run it
```bash
cp .env.example .env
docker compose up -d --build        # Postgres :5432, Kafka :9092, Airflow http://localhost:8080 (admin / admin)
python -m venv .venv && source .venv/bin/activate     # Windows: .venv\Scripts\activate
pip install -r requirements.txt
python generator/generate_batch.py --orders 50000
python generator/load_to_postgres.py
```
Then, in the Airflow UI, switch on and trigger `retail_daily_pipeline`.

Streaming (two terminals):
```bash
python generator/kafka_producer.py --rate 5
python generator/kafka_consumer.py
```
Build the models by hand any time:
```bash
docker exec -it retail_airflow /home/airflow/dbt_venv/bin/dbt build --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt
```
The `retail_stream_refresh` DAG (paused by default) rebuilds the models every 15 minutes.

## Repository layout
```
airflow/            Dockerfile (Airflow + dbt) and DAGs
dbt/                models (staging, marts), seeds, tests, macros, profiles
generator/          data generation, loaders, daily load + validation, Kafka producer/consumer
sql/init/           warehouse schemas and raw tables (run on first start)
sql/checks/         verification and results queries
dashboard/          Streamlit live orders view
docs/               Power BI guide and screenshots
docker-compose.yml  Postgres, Kafka, Airflow
```

## Limitations and next steps
- Airflow runs in local mode (SQLite and the SequentialExecutor). Production would use the Celery or Kubernetes
  executor with a Postgres metadata database.
- The consumer is a single Python process. Higher volumes would use consumer groups across partitions or Spark Structured Streaming.
- The data is simulated. Credentials in the compose file are for local use only.
