select order_id
from {{ ref('fact_sales') }}
where net_amount = 0
