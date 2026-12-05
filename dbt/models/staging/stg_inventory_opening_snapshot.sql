select
    snapshot_date,
    store_id,
    product_id,
    snapshot_id,
    opening_quantity,
    source_updated_at,
    _bronze_record_id,
    _silver_processed_at
from {{ source('silver', 'fact_inventory_opening_snapshot') }}
