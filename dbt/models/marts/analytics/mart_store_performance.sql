select
    d.store_id,
    d.store_name,
    d.region,
    d.city,
    d.store_type,
    d.store_status,
    count(distinct case when s.is_recognized_sale then s.transaction_id end) as total_transactions,
    count(distinct case when s.is_recognized_sale then s.product_id end) as active_sku_count,
    coalesce(sum(case when s.is_recognized_sale then s.quantity else 0 end), 0) as units_sold,
    coalesce(sum(case when s.is_recognized_sale then s.gross_line_amount else 0 end), 0) as gross_sales_amount,
    coalesce(sum(case when s.is_recognized_sale then s.discount_amount else 0 end), 0) as discount_amount,
    coalesce(sum(case when s.is_recognized_sale then s.net_line_amount else 0 end), 0) as net_sales_amount,
    case
        when sum(case when s.is_recognized_sale then s.gross_line_amount else 0 end) > 0
        then sum(case when s.is_recognized_sale then s.discount_amount else 0 end)
             / sum(case when s.is_recognized_sale then s.gross_line_amount else 0 end)
        else 0
    end as discount_rate
from {{ ref('dim_store') }} d
left join {{ ref('fct_pos_sales') }} s
    on d.store_id = s.store_id
group by d.store_id, d.store_name, d.region, d.city, d.store_type, d.store_status
