select 'logistics' as source, tracking_number as record_key, reject_reason, order_id, shipped_at, delivered_at, _ingested_at
from {{ ref('int_shipments_validated') }} where reject_reason is not null
