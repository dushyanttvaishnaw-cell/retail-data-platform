-- Grain: one row per purchase order (single-item POs). Re-exported POs replace the old row.
{{ config(
    materialized='incremental',
    unique_key='po_number',
    incremental_strategy='delete+insert',
    post_hook=[
        "{{ ensure_pk('purchase_order_key') }}",
        "{{ ensure_fk('order_date_key', ref('dim_date'), 'date_key') }}",
        "{{ ensure_fk('supplier_key', ref('dim_supplier'), 'supplier_key') }}",
        "{{ ensure_fk('product_key', ref('dim_product'), 'product_key') }}",
        "{{ ensure_index('order_date_key') }}",
        "{{ ensure_index('supplier_key') }}",
        "{{ ensure_index('po_number') }}",
    ]
) }}

select
    {{ surrogate_key(['po.po_number']) }} as purchase_order_key,
    po.po_number,
    {{ date_key('po.order_date') }} as order_date_key,
    {{ date_key('po.expected_date') }} as expected_date_key,
    {{ date_key('po.received_date') }} as received_date_key,
    po.order_date,
    po.expected_date,
    po.received_date,
    s.supplier_key,
    p.product_key,
    po.po_status,
    po.qty_ordered,
    po.qty_received,
    po.currency,
    po.unit_cost_local,
    po.usd_per_unit as fx_rate_to_usd,
    round(po.unit_cost_local * po.usd_per_unit, 4) as unit_cost_usd,
    round(po.qty_ordered * po.unit_cost_local * po.usd_per_unit, 2) as po_amount_usd,
    round(po.qty_received * po.unit_cost_local * po.usd_per_unit, 2) as received_amount_usd,
    po.received_date - po.order_date as actual_lead_time_days,
    po.received_date - po.expected_date as days_late,
    case when po.received_date is not null then po.received_date <= po.expected_date end as is_on_time,
    round(po.qty_received::numeric / nullif(po.qty_ordered, 0), 4) as fill_rate,
    po.versions_received,
    po._ingested_at as _source_ingested_at,
    now() as _loaded_at
from {{ ref('int_purchase_orders_validated') }} po
join {{ ref('dim_supplier') }} s on s.supplier_id = po.supplier_id
join {{ ref('dim_product') }} p
    on p.sku = po.sku and po.order_date >= p.valid_from and po.order_date < p.valid_to
where po.reject_reason is null
{% if is_incremental() %}
  and po._ingested_at > (select coalesce(max(_source_ingested_at), timestamp '1900-01-01') from {{ this }})
{% endif %}
