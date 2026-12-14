select
    product_id,
    brand,
    category,
    list_price
from {{ source('raw', 'products') }}
