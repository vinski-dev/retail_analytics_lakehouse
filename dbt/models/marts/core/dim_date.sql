with bounds as (
    select
        least(
            coalesce((select min(sales_date) from {{ ref('stg_pos_sales') }}), date '2026-01-01'),
            coalesce((select min(movement_date) from {{ ref('stg_inventory_movements') }}), date '2026-01-01')
        ) as min_date,
        greatest(
            coalesce((select max(sales_date) from {{ ref('stg_pos_sales') }}), date '2026-03-31'),
            coalesce((select max(movement_date) from {{ ref('stg_inventory_movements') }}), date '2026-03-31')
        ) as max_date
),

date_spine as (
    select explode(sequence(min_date, max_date, interval 1 day)) as date_day
    from bounds
)

select
    cast(date_format(date_day, 'yyyyMMdd') as int) as date_key,
    date_day,
    year(date_day) as calendar_year,
    quarter(date_day) as calendar_quarter,
    month(date_day) as calendar_month,
    date_format(date_day, 'MMMM') as month_name,
    weekofyear(date_day) as week_of_year,
    dayofweek(date_day) as day_of_week,
    date_format(date_day, 'EEEE') as day_name,
    (dayofweek(date_day) in (1, 7)) as is_weekend
from date_spine
