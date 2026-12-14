-- Run these after loading. They show the data problems the pipeline must catch later.
SELECT 'total orders'        AS check, count(*) FROM raw.orders
UNION ALL SELECT 'zero-revenue completed', count(*) FROM raw.orders WHERE net_amount = 0 AND status = 'COMPLETED'
UNION ALL SELECT 'null employee_id',       count(*) FROM raw.orders WHERE employee_id IS NULL
UNION ALL SELECT 'returned orders',        count(*) FROM raw.orders WHERE status = 'RETURNED'
UNION ALL SELECT 'duplicate order_ids',    count(*) - count(DISTINCT order_id) FROM raw.orders;

-- Revenue by region (naive: includes the dirty rows, so it will be slightly off)
SELECT s.region, round(sum(o.net_amount), 2) AS net_sales
FROM raw.orders o JOIN raw.stores s USING (store_id)
GROUP BY s.region ORDER BY net_sales DESC;
