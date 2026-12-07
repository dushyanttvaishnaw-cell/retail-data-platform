-- Warehouse exports use different date formats and some send lower-case warehouse codes or
-- repeat lines. Exact repeats are flagged (is_duplicate) so they can be quarantined, not summed twice.
with cleaned as (
    select
        {{ parse_date('snapshot_date') }} as snapshot_date,
        snapshot_date as snapshot_date_raw,
        upper(trim(warehouse_code)) as warehouse_code,
        nullif(upper(trim(sku)), '') as sku,
        {{ to_numeric('qty_on_hand') }}::int as qty_on_hand,
        {{ to_numeric('qty_reserved') }}::int as qty_reserved,
        {{ to_numeric('reorder_point') }}::int as reorder_point,
        {{ to_numeric('unit_cost') }}::numeric(12, 2) as unit_cost_usd,
        _source_file,
        _row_number,
        raw_id,
        _ingested_at
    from {{ source('raw', 'inventory_snapshots') }}
)

select
    *,
    row_number() over (
        partition by snapshot_date, warehouse_code, sku, qty_on_hand, qty_reserved
        order by raw_id
    ) > 1 as is_duplicate
from cleaned
