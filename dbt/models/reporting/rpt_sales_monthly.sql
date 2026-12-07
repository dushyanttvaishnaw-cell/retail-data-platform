-- Monthly sales by category, customer region (as it was at order time, via SCD2) and channel.
select
    d.year_month,
    d.month_start,
    p.category,
    c.region as customer_region,
    f.channel,
    count(distinct f.order_id) as orders,
    count(*) as order_lines,
    sum(f.quantity) filter (where f.is_recognized_revenue) as units_sold,
    sum(f.gross_amount_usd) filter (where f.is_recognized_revenue) as gross_sales_usd,
    sum(f.discount_amount_usd) filter (where f.is_recognized_revenue) as discounts_usd,
    sum(f.net_amount_usd) filter (where f.is_recognized_revenue) as net_revenue_usd,
    sum(f.cost_amount_usd) filter (where f.is_recognized_revenue) as cogs_usd,
    sum(f.gross_margin_usd) filter (where f.is_recognized_revenue) as gross_margin_usd,
    sum(f.net_amount_usd) filter (where f.order_status = 'returned') as returns_usd,
    count(distinct f.order_id) filter (where f.order_status = 'cancelled') as cancelled_orders
from {{ ref('fact_sales') }} f
join {{ ref('dim_date') }} d on d.date_key = f.order_date_key
join {{ ref('dim_product') }} p on p.product_key = f.product_key
join {{ ref('dim_customer') }} c on c.customer_key = f.customer_key
group by 1, 2, 3, 4, 5
