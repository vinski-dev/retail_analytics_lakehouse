select
    movement_date,
    store_id,
    product_id,
    movement_type,
    count(*) as movement_count,
    sum(quantity) as total_quantity,
    sum(signed_quantity) as net_signed_quantity
from {{ ref('fct_inventory_movements') }}
group by movement_date, store_id, product_id, movement_type
