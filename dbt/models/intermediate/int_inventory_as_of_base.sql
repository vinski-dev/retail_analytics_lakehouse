with ranked_snapshots as (
    select
        store_id,
        product_id,
        snapshot_id,
        snapshot_date,
        opening_quantity,
        source_updated_at,
        row_number() over (
            partition by store_id, product_id
            order by snapshot_date desc, source_updated_at desc, snapshot_id desc
        ) as rn
    from {{ ref('stg_inventory_opening_snapshot') }}
),

latest_snapshot as (
    select
        store_id,
        product_id,
        snapshot_id,
        snapshot_date,
        opening_quantity
    from ranked_snapshots
    where rn = 1
),

movement_totals as (
    select
        m.store_id,
        m.product_id,
        sum(case when m.movement_type = 'RECEIPT' then m.quantity else 0 end) as receipt_qty,
        sum(case when m.movement_type = 'RETURN' then m.quantity else 0 end) as return_qty,
        sum(case when m.movement_type = 'SALE' then m.quantity else 0 end) as sale_qty,
        sum(case when m.movement_type = 'ADJUSTMENT' then m.signed_quantity else 0 end) as adjustment_net_qty,
        sum(m.signed_quantity) as net_movement_qty
    from {{ ref('stg_inventory_movements') }} m
    left join latest_snapshot s
        on m.store_id = s.store_id
        and m.product_id = s.product_id
    where s.snapshot_date is null
       or m.movement_timestamp >= cast(s.snapshot_date as timestamp_ntz)
    group by m.store_id, m.product_id
),

all_keys as (
    select store_id, product_id from latest_snapshot
    union
    select store_id, product_id from movement_totals
)

select
    k.store_id,
    k.product_id,
    s.snapshot_date as opening_snapshot_date,
    s.snapshot_id as opening_snapshot_id,
    coalesce(s.opening_quantity, cast(0.00 as decimal(12, 2))) as opening_quantity,
    coalesce(mt.receipt_qty, cast(0.00 as decimal(12, 2))) as receipt_qty,
    coalesce(mt.return_qty, cast(0.00 as decimal(12, 2))) as return_qty,
    coalesce(mt.sale_qty, cast(0.00 as decimal(12, 2))) as sale_qty,
    coalesce(mt.adjustment_net_qty, cast(0.00 as decimal(12, 2))) as adjustment_net_qty,
    coalesce(mt.net_movement_qty, cast(0.00 as decimal(12, 2))) as net_movement_qty,
    cast(
        coalesce(s.opening_quantity, 0) + coalesce(mt.net_movement_qty, 0)
        as decimal(14, 2)
    ) as on_hand_quantity
from all_keys k
left join latest_snapshot s
    on k.store_id = s.store_id
    and k.product_id = s.product_id
left join movement_totals mt
    on k.store_id = mt.store_id
    and k.product_id = mt.product_id
