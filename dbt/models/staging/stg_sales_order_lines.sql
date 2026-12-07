-- One row per order line, exploded from the latest order document.
select
    o.order_id || '-' || (l->>'line_no') as order_line_id,
    o.order_id,
    (l->>'line_no')::int as line_no,
    upper(trim(l->>'sku')) as sku,
    {{ to_numeric("l->>'quantity'") }}::int as quantity,
    {{ to_numeric("l->>'unit_price'") }}::numeric(12, 2) as unit_price_local,
    coalesce({{ to_numeric("l->>'discount_pct'") }}, 0)::numeric(5, 2) as discount_pct,
    o.order_ts,
    o.order_date,
    o.currency,
    o._ingested_at
from {{ ref('stg_sales_orders') }} o
cross join lateral jsonb_array_elements(o.lines_json) l
