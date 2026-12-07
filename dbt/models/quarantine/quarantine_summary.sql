-- Every rejected record in one place: transformation-layer rejects (dbt) and ingestion-layer rejects (ops.quarantine).
select 'transform' as layer, source, reject_reason, count(*) as records from {{ ref('q_sales_lines') }} group by 1, 2, 3
union all select 'transform', source, reject_reason, count(*) from {{ ref('q_inventory') }} group by 1, 2, 3
union all select 'transform', source, reject_reason, count(*) from {{ ref('q_purchase_orders') }} group by 1, 2, 3
union all select 'transform', source, reject_reason, count(*) from {{ ref('q_shipments') }} group by 1, 2, 3
union all select 'ingestion', source, reason, count(*) from {{ source('ops', 'quarantine') }} group by 1, 2, 3
