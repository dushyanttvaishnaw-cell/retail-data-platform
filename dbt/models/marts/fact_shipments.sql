-- depends_on: {{ ref('stg_sales_orders') }}
-- Grain: one row per shipment (tracking number).
{{ config(
    materialized='incremental',
    unique_key='tracking_number',
    incremental_strategy='delete+insert',
    post_hook=[
        "{{ ensure_pk('shipment_key') }}",
        "{{ ensure_fk('shipped_date_key', ref('dim_date'), 'date_key') }}",
        "{{ ensure_fk('customer_key', ref('dim_customer'), 'customer_key') }}",
        "{{ ensure_fk('warehouse_key', ref('dim_warehouse'), 'warehouse_key') }}",
        "{{ ensure_index('shipped_date_key') }}",
        "{{ ensure_index('order_id') }}",
        "{{ ensure_index('carrier') }}",
    ]
) }}

with order_customer as (
    select distinct on (order_id) order_id, customer_key
    from {{ ref('fact_sales') }}
    order by order_id, line_no
)

select
    {{ surrogate_key(['s.tracking_number']) }} as shipment_key,
    s.tracking_number,
    s.order_id,
    s.carrier,
    {{ date_key('s.shipped_at') }} as shipped_date_key,
    {{ date_key('s.delivered_at') }} as delivered_date_key,
    s.shipped_at,
    s.delivered_at,
    s.promised_date,
    coalesce(oc.customer_key, -1) as customer_key,
    coalesce(w.warehouse_key, -1) as warehouse_key,
    s.shipment_status,
    s.destination_city,
    s.destination_state,
    s.shipping_cost as shipping_cost_usd,
    s.weight_kg,
    round(extract(epoch from (s.delivered_at - s.shipped_at)) / 86400.0, 2) as transit_days,
    case when s.delivered_at is not null then s.delivered_at::date <= s.promised_date end as is_on_time,
    s.records_received,
    s._ingested_at as _source_ingested_at,
    now() as _loaded_at
from {{ ref('int_shipments_validated') }} s
left join order_customer oc on oc.order_id = s.order_id
left join {{ ref('dim_warehouse') }} w on w.warehouse_code = s.origin_warehouse
where s.reject_reason is null
{% if is_incremental() %}
  and (
      s._ingested_at > (select coalesce(max(_source_ingested_at), timestamp '1900-01-01') from {{ this }})
      -- late-arriving parent: the shipment arrived before its order; pick it up once the order lands
      or s.order_id in (
          select order_id from {{ ref('stg_sales_orders') }}
          where _ingested_at > (select coalesce(max(_loaded_at), timestamp '1900-01-01') from {{ this }})
      )
  )
{% endif %}
