select 'sales_api' as source, order_line_id as record_key, reject_reason, order_id, sku, quantity, order_ts, _ingested_at
from {{ ref('int_sales_lines_validated') }} where reject_reason is not null
