select
    sales_date,
    store_id,
    count(distinct case when is_recognized_sale then transaction_id end) as transaction_count,
    {{ recognized_sale_sum('quantity') }} as units_sold,
    {{ recognized_sale_sum('gross_line_amount') }} as gross_sales_amount,
    {{ recognized_sale_sum('discount_amount') }} as discount_amount,
    {{ recognized_sale_sum('net_line_amount') }} as net_sales_amount,
    sum(case when status = 'CANCELLED' then net_line_amount else 0 end) as cancelled_amount,
    sum(case when status = 'PENDING' then net_line_amount else 0 end) as pending_amount
from {{ ref('fct_pos_sales') }}
group by sales_date, store_id
