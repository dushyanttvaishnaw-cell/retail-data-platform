select
    p.sku,
    max(p.product_name) as product_name,
    max(p.category) as category,
    max(p.brand) as brand,
    sum(f.quantity) as units_sold,
    sum(f.net_amount_usd) as net_revenue_usd,
    sum(f.gross_margin_usd) as gross_margin_usd,
    round(sum(f.gross_margin_usd) / nullif(sum(f.net_amount_usd), 0), 4) as margin_pct
from {{ ref('fact_sales') }} f
join {{ ref('dim_product') }} p on p.product_key = f.product_key
where f.is_recognized_revenue
group by p.sku
