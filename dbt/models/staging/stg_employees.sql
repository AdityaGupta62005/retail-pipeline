select
    employee_id,
    store_id,
    full_name,
    role
from {{ source('raw', 'employees') }}
