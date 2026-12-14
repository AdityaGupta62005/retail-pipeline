select
    store_id,
    store_name,
    area,
    region,
    monthly_target
from {{ source('raw', 'stores') }}
