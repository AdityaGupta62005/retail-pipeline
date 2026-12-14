-- Streamed orders so far (ids start with STR)
SELECT count(*) AS streamed_rows,
       count(DISTINCT order_id) AS distinct_orders,
       count(*) - count(DISTINCT order_id) AS duplicate_deliveries,
       max(ingested_at) AS last_ingested
FROM raw.orders WHERE order_id LIKE 'STR%';

-- Same orders after dbt: duplicates removed, zero-revenue moved aside
SELECT count(*) AS orders_in_fact_sales
FROM marts.fact_sales WHERE order_id LIKE 'STR%';
