select
    transaction_id,
    line_number,
    store_id,
    product_id,
    customer_id,
    pricing_sk,
    quantity,
    unit_price,
    catalog_unit_price,
    discount_amount,
    gross_line_amount,
    net_line_amount,
    status,
    is_recognized_sale,
    transaction_timestamp,
    sales_date
from {{ ref('int_pos_sales_with_catalog_price') }}
