-- Valid sales and returns. Zero-revenue "completed" orders are excluded (see fact_excluded_orders)
-- so they cannot inflate bill counts.
select
    order_id,
    order_date,
    order_ts,
    store_id,
    coalesce(employee_id, 'UNASSIGNED')  as employee_id,
    product_id,
    quantity,
    gross_amount,
    discount_pct,
    net_amount,
    status,
    is_return
from {{ ref('stg_orders') }}
where not is_zero_revenue
