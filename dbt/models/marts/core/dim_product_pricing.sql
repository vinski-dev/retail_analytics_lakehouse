select
    pricing_sk,
    product_id,
    unit_price,
    effective_from,
    effective_to,
    (effective_to is null) as is_current_price,
    source_version,
    source_updated_at
from {{ ref('stg_product_pricing') }}
