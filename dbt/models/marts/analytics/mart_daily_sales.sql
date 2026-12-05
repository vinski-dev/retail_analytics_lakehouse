select
    sales_date,
    store_id,
    count(distinct case when is_recognized_sale then transaction_id end) as transaction_count,
    sum(case when is_recognized_sale then quantity else 0 end) as units_sold,
    sum(case when is_recognized_sale then gross_line_amount else 0 end) as gross_sales_amount,
    sum(case when is_recognized_sale then discount_amount else 0 end) as discount_amount,
    sum(case when is_recognized_sale then net_line_amount else 0 end) as net_sales_amount,
    sum(case when status = 'CANCELLED' then net_line_amount else 0 end) as cancelled_amount,
    sum(case when status = 'PENDING' then net_line_amount else 0 end) as pending_amount
from {{ ref('fct_pos_sales') }}
group by sales_date, store_id
