select
    d.store_id,
    d.store_name,
    d.region,
    d.city,
    d.store_type,
    d.store_status,
    count(distinct case when s.is_recognized_sale then s.transaction_id end) as total_transactions,
    count(distinct case when s.is_recognized_sale then s.product_id end) as active_sku_count,
    coalesce({{ recognized_sale_sum('s.quantity', 's.is_recognized_sale') }}, 0) as units_sold,
    coalesce({{ recognized_sale_sum('s.gross_line_amount', 's.is_recognized_sale') }}, 0) as gross_sales_amount,
    coalesce({{ recognized_sale_sum('s.discount_amount', 's.is_recognized_sale') }}, 0) as discount_amount,
    coalesce({{ recognized_sale_sum('s.net_line_amount', 's.is_recognized_sale') }}, 0) as net_sales_amount,
    case
        when {{ recognized_sale_sum('s.gross_line_amount', 's.is_recognized_sale') }} > 0
        then {{ recognized_sale_sum('s.discount_amount', 's.is_recognized_sale') }}
             / {{ recognized_sale_sum('s.gross_line_amount', 's.is_recognized_sale') }}
        else 0
    end as discount_rate
from {{ ref('dim_store') }} d
left join {{ ref('fct_pos_sales') }} s
    on d.store_id = s.store_id
group by d.store_id, d.store_name, d.region, d.city, d.store_type, d.store_status
