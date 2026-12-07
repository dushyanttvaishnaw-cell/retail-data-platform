select 'inventory' as source, _source_file || ':' || _row_number as record_key, reject_reason,
       snapshot_date_raw, warehouse_code, sku, qty_on_hand, _ingested_at
from {{ ref('int_inventory_validated') }} where reject_reason is not null
