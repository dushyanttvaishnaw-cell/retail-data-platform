-- Latest version of each purchase order. The ERP re-exports recent months when receipts change,
-- so a PO can arrive several times; the newest last_modified wins.
-- Supplier ids arrive as SUP0001 / sup-0001 and item codes as el00001: both are normalised.
with cleaned as (
    select
        upper(trim(po_number)) as po_number,
        'SUP' || lpad(regexp_replace(upper(trim(supplier_id)), '[^0-9]', '', 'g'), 4, '0') as supplier_id,
        supplier_id as supplier_id_raw,
        upper(substr(trim(item_code), 1, 2)) || '-' || substr(trim(item_code), 3) as sku,
        item_code as item_code_raw,
        {{ parse_date('order_date') }} as order_date,
        {{ parse_date('expected_date') }} as expected_date,
        {{ parse_date('received_date') }} as received_date,
        {{ to_numeric('qty_ordered') }}::int as qty_ordered,
        coalesce({{ to_numeric('qty_received') }}, 0)::int as qty_received,
        {{ to_numeric('unit_cost') }}::numeric(12, 4) as unit_cost_local,
        upper(trim(currency)) as currency,
        initcap(lower(trim(status))) as po_status,
        {{ parse_timestamp('last_modified') }} as last_modified,
        raw_id,
        _ingested_at
    from {{ source('raw', 'purchase_orders') }}
    where nullif(trim(po_number), '') is not null
)

select *
from (
    select *, row_number() over (partition by po_number order by last_modified desc, _ingested_at desc, raw_id desc) as rn,
              count(*) over (partition by po_number) as versions_received
    from cleaned
) d
where rn = 1
