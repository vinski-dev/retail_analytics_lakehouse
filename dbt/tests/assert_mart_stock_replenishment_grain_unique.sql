select
    store_id,
    product_id
from {{ ref('mart_stock_replenishment') }}
group by store_id, product_id
having count(*) > 1
