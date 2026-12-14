-- Includes an UNASSIGNED member so orders with a missing employee_id still join cleanly.
select
    employee_id,
    store_id,
    full_name,
    role
from {{ ref('stg_employees') }}

union all

select
    'UNASSIGNED'              as employee_id,
    cast(null as text)        as store_id,
    'Unassigned'              as full_name,
    'UNASSIGNED'              as role
