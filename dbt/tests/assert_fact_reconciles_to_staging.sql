-- Reconciliation: fact_sales + excluded orders must equal total staged net sales.
with staged as (
    select coalesce(sum(net_amount), 0) as total from {{ ref('stg_orders') }}
),
modelled as (
    select
        (select coalesce(sum(net_amount), 0) from {{ ref('fact_sales') }})
      + (select coalesce(sum(net_amount), 0) from {{ ref('fact_excluded_orders') }}) as total
)
select staged.total as staged_total, modelled.total as modelled_total
from staged, modelled
where abs(staged.total - modelled.total) > 0.01
