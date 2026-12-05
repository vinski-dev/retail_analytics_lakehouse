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
    source_updated_at,
    effective_from,
    effective_to,
    is_current,
    _bronze_record_id,
    _silver_processed_at
from {{ source('silver', 'dim_product_history') }}
