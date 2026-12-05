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
    source_updated_at
from {{ ref('stg_store_history') }}
where is_current = true
