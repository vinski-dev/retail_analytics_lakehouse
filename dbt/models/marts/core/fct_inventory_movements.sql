select
    movement_id,
    store_id,
    product_id,
    movement_type,
    quantity,
    signed_quantity,
    movement_timestamp,
    movement_date,
    reference_transaction_id,
    reason_code,
    source_version,
    source_event_id
from {{ ref('stg_inventory_movements') }}
