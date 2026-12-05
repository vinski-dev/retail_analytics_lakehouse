select
    s.transaction_id,
    s.line_number,
    s.store_id,
    s.product_id,
    s.customer_id,
    s.quantity,
    s.unit_price,
    s.discount_amount,
    s.gross_line_amount,
    s.net_line_amount,
    s.status,
    s.is_recognized_sale,
    s.transaction_timestamp,
    s.sales_date,
    p.pricing_sk,
    p.unit_price as catalog_unit_price,
    p.effective_from as price_effective_from,
    p.effective_to as price_effective_to
from {{ ref('stg_pos_sales') }} s
left join {{ ref('stg_product_pricing') }} p
    on s.product_id = p.product_id
    and s.transaction_timestamp >= p.effective_from
    and (p.effective_to is null or s.transaction_timestamp < p.effective_to)
