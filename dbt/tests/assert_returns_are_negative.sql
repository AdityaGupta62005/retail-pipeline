-- Returned orders must reduce sales. Any row returned here is a failure.
select order_id
from {{ ref('fact_sales') }}
where is_return and net_amount >= 0
