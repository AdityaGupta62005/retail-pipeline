-- Real numbers from YOUR run, for the README and resume. Run after dbt build.
SELECT 'raw order rows' AS metric, count(*) AS value FROM raw.orders
UNION ALL SELECT 'distinct orders after dedup (staging)', count(*) FROM staging.stg_orders
UNION ALL SELECT 'duplicate rows removed', (SELECT count(*) FROM raw.orders) - (SELECT count(*) FROM staging.stg_orders)
UNION ALL SELECT 'zero-revenue orders quarantined', count(*) FROM marts.fact_excluded_orders
UNION ALL SELECT 'valid orders in fact_sales', count(*) FROM marts.fact_sales
UNION ALL SELECT 'orders streamed via Kafka', count(DISTINCT order_id) FROM raw.orders WHERE order_id LIKE 'STR%'
UNION ALL SELECT 'daily data-quality checks logged', count(*) FROM staging.dq_log;
