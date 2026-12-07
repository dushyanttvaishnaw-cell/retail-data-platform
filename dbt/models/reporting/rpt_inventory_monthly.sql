select
    i.snapshot_date,
    to_char(i.snapshot_date, 'YYYY-MM') as year_month,
    w.warehouse_code,
    w.warehouse_name,
    p.category,
    count(*) as sku_locations,
    sum(i.qty_on_hand) as units_on_hand,
    sum(i.qty_available) as units_available,
    sum(i.inventory_value_usd) as inventory_value_usd,
    count(*) filter (where i.is_below_reorder_point) as below_reorder_point,
    count(*) filter (where i.is_stockout) as stockouts
from {{ ref('fact_inventory') }} i
join {{ ref('dim_warehouse') }} w on w.warehouse_key = i.warehouse_key
join {{ ref('dim_product') }} p on p.product_key = i.product_key
group by 1, 2, 3, 4, 5
