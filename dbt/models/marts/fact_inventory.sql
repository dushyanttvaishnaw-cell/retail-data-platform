-- Grain: one row per warehouse x SKU x month-end snapshot.
{{ config(
    materialized='incremental',
    unique_key='inventory_key',
    incremental_strategy='delete+insert',
    post_hook=[
        "{{ ensure_pk('inventory_key') }}",
        "{{ ensure_fk('snapshot_date_key', ref('dim_date'), 'date_key') }}",
        "{{ ensure_fk('product_key', ref('dim_product'), 'product_key') }}",
        "{{ ensure_fk('warehouse_key', ref('dim_warehouse'), 'warehouse_key') }}",
        "{{ ensure_index('snapshot_date_key') }}",
        "{{ ensure_index('warehouse_key') }}",
        "{{ ensure_index('product_key') }}",
    ]
) }}

select
    {{ surrogate_key(['i.snapshot_date', 'i.warehouse_code', 'i.sku']) }} as inventory_key,
    {{ date_key('i.snapshot_date') }} as snapshot_date_key,
    i.snapshot_date,
    w.warehouse_key,
    p.product_key,
    i.qty_on_hand,
    coalesce(i.qty_reserved, 0) as qty_reserved,
    greatest(i.qty_on_hand - coalesce(i.qty_reserved, 0), 0) as qty_available,
    i.reorder_point,
    i.unit_cost_usd,
    round(i.qty_on_hand * i.unit_cost_usd, 2) as inventory_value_usd,
    i.qty_on_hand <= i.reorder_point as is_below_reorder_point,
    i.qty_on_hand = 0 as is_stockout,
    i._ingested_at as _source_ingested_at,
    now() as _loaded_at
from {{ ref('int_inventory_validated') }} i
join {{ ref('dim_warehouse') }} w on w.warehouse_code = i.warehouse_code
join {{ ref('dim_product') }} p
    on p.sku = i.sku and i.snapshot_date >= p.valid_from and i.snapshot_date < p.valid_to
where i.reject_reason is null
{% if is_incremental() %}
  and i._ingested_at > (select coalesce(max(_source_ingested_at), timestamp '1900-01-01') from {{ this }})
{% endif %}
