-- Assert global inventory balance reconciles to validated baseline: 4,249,300.26 units
select
    sum(opening_quantity) as opening_qty,
    sum(receipt_qty) as receipt_qty,
    sum(return_qty) as return_qty,
    sum(sale_qty) as sale_qty,
    sum(on_hand_quantity) as on_hand_qty
from {{ ref('mart_inventory_position') }}
having round(sum(on_hand_quantity), 2) <> 4249300.26
