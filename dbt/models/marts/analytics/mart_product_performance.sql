with pos_agg as (
    select
        product_id,
        sum(case when is_recognized_sale then quantity else 0 end) as units_sold,
        sum(case when is_recognized_sale then gross_line_amount else 0 end) as gross_sales_amount,
        sum(case when is_recognized_sale then discount_amount else 0 end) as discount_amount,
        sum(case when is_recognized_sale then net_line_amount else 0 end) as net_sales_amount
    from {{ ref('fct_pos_sales') }}
    group by product_id
),

return_agg as (
    select
        product_id,
        sum(case when movement_type = 'RETURN' then quantity else 0 end) as return_units
    from {{ ref('fct_inventory_movements') }}
    group by product_id
)

select
    p.product_id,
    p.product_name,
    p.category_id,
    p.category_name,
    p.brand,
    p.unit_of_measure,
    p.product_status,
    coalesce(sa.units_sold, 0) as units_sold,
    coalesce(sa.gross_sales_amount, 0) as gross_sales_amount,
    coalesce(sa.discount_amount, 0) as discount_amount,
    coalesce(sa.net_sales_amount, 0) as net_sales_amount,
    case
        when coalesce(sa.units_sold, 0) > 0
        then sa.net_sales_amount / sa.units_sold
        else 0
    end as avg_realized_unit_price,
    coalesce(ra.return_units, 0) as return_units,
    case
        when coalesce(sa.units_sold, 0) > 0
        then coalesce(ra.return_units, 0) / sa.units_sold
        else 0
    end as return_rate
from {{ ref('dim_product') }} p
left join pos_agg sa on p.product_id = sa.product_id
left join return_agg ra on p.product_id = ra.product_id
