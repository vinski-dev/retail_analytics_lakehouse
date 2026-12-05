-- Assert recognized POS sales reconcile to 240,490.58 units and 66,950,600.25 gross (ROUND_HALF_EVEN)
select
    sum(quantity) as total_units,
    sum(gross_line_amount) as total_gross
from {{ ref('fct_pos_sales') }}
where is_recognized_sale
having round(sum(quantity), 2) <> 240490.58
    or round(sum(gross_line_amount), 2) <> 66950600.25
