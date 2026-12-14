-- Simulated incentive policy: role-based rate on net sales, x1.25 if the store hit its monthly target.
-- Rates live in seeds/incentive_policy.csv so the policy is data, not hard-coded logic.
with emp_sales as (

    select
        employee_id,
        store_id,
        cast(date_trunc('month', order_date) as date)                         as sales_month,
        sum(net_amount)                                                       as net_sales,
        count(distinct case when not is_return then order_id end)             as bill_count
    from {{ ref('fact_sales') }}
    group by 1, 2, 3

)

select
    es.employee_id,
    e.full_name,
    e.role,
    es.store_id,
    es.sales_month,
    es.net_sales,
    es.bill_count,
    cast(p.incentive_rate as numeric(6, 4))                                   as incentive_rate,
    sp.target_attainment_pct,
    case when sp.target_attainment_pct >= 100 then 1.25 else 1.0 end          as target_multiplier,
    round(
        greatest(es.net_sales, 0) * cast(p.incentive_rate as numeric(6, 4))
        * case when sp.target_attainment_pct >= 100 then 1.25 else 1.0 end,
        2
    )                                                                         as incentive_amount
from emp_sales es
join {{ ref('dim_employee') }} e              on e.employee_id = es.employee_id
join {{ ref('incentive_policy') }} p          on p.role = e.role
join {{ ref('store_monthly_performance') }} sp
     on sp.store_id = es.store_id and sp.sales_month = es.sales_month
