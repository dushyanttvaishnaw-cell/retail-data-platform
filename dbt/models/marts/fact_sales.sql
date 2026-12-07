-- depends_on: {{ ref('stg_sales_orders') }}
-- Grain: one row per order line. Incremental: only orders whose source rows arrived since the
-- last load are rebuilt (delete+insert by order_id), which covers new orders, late-arriving
-- orders and status changes on old orders.
{{ config(
    materialized='incremental',
    unique_key='order_id',
    incremental_strategy='delete+insert',
    post_hook=[
        "{{ ensure_pk('sales_key') }}",
        "{{ ensure_fk('order_date_key', ref('dim_date'), 'date_key') }}",
        "{{ ensure_fk('customer_key', ref('dim_customer'), 'customer_key') }}",
        "{{ ensure_fk('product_key', ref('dim_product'), 'product_key') }}",
        "{{ ensure_fk('warehouse_key', ref('dim_warehouse'), 'warehouse_key') }}",
        "{{ ensure_index('order_date_key') }}",
        "{{ ensure_index('customer_key') }}",
        "{{ ensure_index('product_key') }}",
        "{{ ensure_index('order_id') }}",
    ]
) }}

with lines as (
    select *
    from {{ ref('int_sales_lines_validated') }}
    where reject_reason is null
    {% if is_incremental() %}
      and order_id in (
          select order_id from {{ ref('stg_sales_orders') }}
          where _ingested_at > (select coalesce(max(_source_ingested_at), timestamp '1900-01-01') from {{ this }})
      )
    {% endif %}
)

select
    {{ surrogate_key(['l.order_line_id']) }} as sales_key,
    l.order_line_id,
    l.order_id,
    l.line_no,
    {{ date_key('l.order_date') }} as order_date_key,
    l.order_ts,
    coalesce(c.customer_key, -1) as customer_key,
    p.product_key,
    coalesce(w.warehouse_key, -1) as warehouse_key,
    l.channel,
    l.fulfillment_type,
    l.order_status,
    l.customer_match_method,
    l.currency,
    l.quantity,
    l.unit_price_local,
    l.usd_per_unit as fx_rate_to_usd,
    round(l.unit_price_local * l.usd_per_unit, 2) as unit_price_usd,
    p.list_price_usd,
    l.discount_pct,
    round(l.quantity * l.unit_price_local * l.usd_per_unit, 2) as gross_amount_usd,
    round(l.quantity * l.unit_price_local * l.usd_per_unit * l.discount_pct / 100, 2) as discount_amount_usd,
    round(l.quantity * l.unit_price_local * l.usd_per_unit * (1 - l.discount_pct / 100), 2) as net_amount_usd,
    round(l.quantity * p.unit_cost_usd, 2) as cost_amount_usd,
    round(l.quantity * l.unit_price_local * l.usd_per_unit * (1 - l.discount_pct / 100) - l.quantity * p.unit_cost_usd, 2) as gross_margin_usd,
    l.order_status in ('completed', 'shipped') as is_recognized_revenue,
    l._ingested_at as _source_ingested_at,
    now() as _loaded_at
from lines l
join {{ ref('dim_product') }} p
    on p.sku = l.sku and l.order_ts >= p.valid_from and l.order_ts < p.valid_to
left join {{ ref('dim_customer') }} c
    on c.customer_id = l.customer_id and l.order_ts >= c.valid_from and l.order_ts < c.valid_to
left join {{ ref('dim_warehouse') }} w
    on w.warehouse_code = l.ship_from_warehouse
