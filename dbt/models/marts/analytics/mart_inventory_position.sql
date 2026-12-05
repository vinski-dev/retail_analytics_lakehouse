select
    b.store_id,
    st.store_name,
    st.region,
    b.product_id,
    pr.product_name,
    pr.category_name,
    b.opening_snapshot_date,
    b.opening_snapshot_id,
    b.opening_quantity,
    b.receipt_qty,
    b.return_qty,
    b.sale_qty,
    b.adjustment_net_qty,
    b.net_movement_qty,
    b.on_hand_quantity
from {{ ref('int_inventory_as_of_base') }} b
left join {{ ref('dim_store') }} st on b.store_id = st.store_id
left join {{ ref('dim_product') }} pr on b.product_id = pr.product_id
