select 'erp' as source, po_number as record_key, reject_reason, supplier_id_raw, item_code_raw, order_date, _ingested_at
from {{ ref('int_purchase_orders_validated') }} where reject_reason is not null
