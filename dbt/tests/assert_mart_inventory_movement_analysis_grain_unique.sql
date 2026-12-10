select
    movement_date,
    store_id,
    product_id,
    movement_type
from {{ ref('mart_inventory_movement_analysis') }}
group by movement_date, store_id, product_id, movement_type
having count(*) > 1
