select
    pricing_sk,
    product_id,
    unit_price,
    effective_from,
    effective_to,
    source_version,
    source_updated_at,
    _bronze_record_id,
    _silver_processed_at
from {{ source('silver', 'dim_product_pricing') }}
