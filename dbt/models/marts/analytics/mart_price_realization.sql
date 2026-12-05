select
    dp.pricing_sk,
    dp.product_id,
    p.product_name,
    p.category_name,
    dp.effective_from,
    dp.effective_to,
    dp.is_current_price,
    dp.unit_price as catalog_price,
    coalesce(sum(case when s.is_recognized_sale then s.quantity else 0 end), 0) as units_sold,
    coalesce(sum(case when s.is_recognized_sale then s.gross_line_amount else 0 end), 0) as gross_sales_amount,
    coalesce(sum(case when s.is_recognized_sale then s.discount_amount else 0 end), 0) as discount_amount,
    coalesce(sum(case when s.is_recognized_sale then s.net_line_amount else 0 end), 0) as net_sales_amount,
    case
        when sum(case when s.is_recognized_sale then s.quantity else 0 end) > 0
        then sum(case when s.is_recognized_sale then s.net_line_amount else 0 end)
             / sum(case when s.is_recognized_sale then s.quantity else 0 end)
        else null
    end as realized_net_selling_price,
    case
        when sum(case when s.is_recognized_sale then s.quantity else 0 end) > 0
             and dp.unit_price > 0
        then (
            (sum(case when s.is_recognized_sale then s.net_line_amount else 0 end)
             / sum(case when s.is_recognized_sale then s.quantity else 0 end))
            / dp.unit_price
        ) * 100.0
        else null
    end as price_realization_pct
from {{ ref('dim_product_pricing') }} dp
left join {{ ref('dim_product') }} p
    on dp.product_id = p.product_id
left join {{ ref('fct_pos_sales') }} s
    on dp.pricing_sk = s.pricing_sk
group by
    dp.pricing_sk,
    dp.product_id,
    p.product_name,
    p.category_name,
    dp.effective_from,
    dp.effective_to,
    dp.is_current_price,
    dp.unit_price
