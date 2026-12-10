select
    sales_date,
    store_id
from {{ ref('mart_daily_sales') }}
group by sales_date, store_id
having count(*) > 1
