select
    i.*,
    case
        when i.is_duplicate then 'duplicate row in export'
        when i.sku is null then 'missing sku'
        when i.snapshot_date is null then 'unparseable snapshot date'
        when w.warehouse_code is null then 'unknown warehouse'
        when not exists (select 1 from {{ ref('stg_product_catalog') }} p where p.sku = i.sku) then 'unknown sku'
        when i.qty_on_hand < 0 then 'negative quantity on hand'
    end as reject_reason
from {{ ref('stg_inventory_snapshots') }} i
left join {{ ref('warehouses') }} w on w.warehouse_code = i.warehouse_code
