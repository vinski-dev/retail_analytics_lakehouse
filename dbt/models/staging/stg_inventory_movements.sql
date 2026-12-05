select
    movement_id,
    store_id,
    product_id,
    movement_type,
    quantity,
    signed_quantity,
    movement_timestamp,
    cast(movement_timestamp as date) as movement_date,
    reference_transaction_id,
    reason_code,
    source_updated_at,
    source_version,
    source_event_id,
    _bronze_record_id,
    _silver_processed_at
from {{ source('silver', 'fact_inventory_movements') }}
