with sales as (

    select
        store_id,
        cast(date_trunc('month', order_date) as date)                         as sales_month,
        sum(net_amount)                                                       as net_sales,
        -sum(case when is_return then net_amount else 0 end)                  as returns_amount,
        count(distinct case when not is_return then order_id end)             as bill_count,
        count(distinct case when is_return then order_id end)                 as return_count
    from {{ ref('fact_sales') }}
    group by 1, 2

)

select
    s.store_id,
    st.store_name,
    st.region,
    s.sales_month,
    s.net_sales,
    s.returns_amount,
    s.bill_count,
    s.return_count,
    st.monthly_target,
    round(100.0 * s.net_sales / nullif(st.monthly_target, 0), 2)              as target_attainment_pct
from sales s
join {{ ref('dim_store') }} st on st.store_id = s.store_id
