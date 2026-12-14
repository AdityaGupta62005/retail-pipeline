-- Orders kept out of fact_sales, with the reason, so nothing disappears silently.
select
    order_id,
    order_date,
    store_id,
    net_amount,
    status,
    'zero_revenue_completed_order' as exclusion_reason
from {{ ref('stg_orders') }}
where is_zero_revenue
