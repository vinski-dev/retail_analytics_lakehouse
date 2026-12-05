select
    product_sk,
    product_id,
    product_name,
    category_id,
    category_name,
    brand,
    unit_of_measure,
    product_status,
    source_version,
    source_updated_at
from {{ ref('stg_product_history') }}
where is_current = true
