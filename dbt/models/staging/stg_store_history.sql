select
    store_sk,
    store_id,
    store_name,
    region,
    city,
    province,
    store_type,
    opening_date,
    store_status,
    source_version,
    source_updated_at,
    effective_from,
    effective_to,
    is_current,
    _bronze_record_id,
    _silver_processed_at
from {{ source('silver', 'dim_store_history') }}
