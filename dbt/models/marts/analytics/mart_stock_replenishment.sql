with max_sales as (
    select max(sales_date) as max_sales_date
    from {{ ref('fct_pos_sales') }}
    where is_recognized_sale
),

trailing_30d as (
    select
        s.store_id,
        s.product_id,
        sum(s.quantity) / 30.0 as avg_daily_units_sold
    from {{ ref('fct_pos_sales') }} s
    cross join max_sales m
    where s.is_recognized_sale
      and s.sales_date > date_sub(m.max_sales_date, 30)
      and s.sales_date <= m.max_sales_date
    group by s.store_id, s.product_id
)

select
    ip.store_id,
    ip.store_name,
    ip.product_id,
    ip.product_name,
    ip.category_name,
    ip.on_hand_quantity,
    coalesce(t.avg_daily_units_sold, 0) as avg_daily_units_sold,
    case
        when coalesce(t.avg_daily_units_sold, 0) > 0
        then ip.on_hand_quantity / t.avg_daily_units_sold
        else null
    end as days_of_supply,
    case
        when ip.on_hand_quantity <= 0 then 'OUT_OF_STOCK'
        when coalesce(t.avg_daily_units_sold, 0) > 0
             and (ip.on_hand_quantity / t.avg_daily_units_sold) < 7 then 'LOW_STOCK'
        when coalesce(t.avg_daily_units_sold, 0) > 0
             and (ip.on_hand_quantity / t.avg_daily_units_sold) > 90 then 'OVERSTOCK'
        else 'HEALTHY'
    end as stock_status
from {{ ref('mart_inventory_position') }} ip
left join trailing_30d t
    on ip.store_id = t.store_id
    and ip.product_id = t.product_id
