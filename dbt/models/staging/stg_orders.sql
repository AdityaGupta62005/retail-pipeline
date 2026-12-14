-- Cleans raw.orders: removes exact duplicate deliveries and adds data-quality flags.
with source as (

    select * from {{ source('raw', 'orders') }}

),

ranked as (

    select
        *,
        row_number() over (
            partition by order_id
            order by ingested_at, order_ts
        ) as rn
    from source

)

select
    order_id,
    store_id,
    employee_id,
    product_id,
    order_ts,
    cast(order_ts as date)                      as order_date,
    quantity,
    gross_amount,
    discount_pct,
    net_amount,
    status,
    currency,
    (status = 'RETURNED')                       as is_return,
    (net_amount = 0 and status = 'COMPLETED')   as is_zero_revenue,
    (employee_id is not null)                   as has_employee
from ranked
where rn = 1
