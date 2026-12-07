-- Warn-level: shipped orders older than 14 days (relative to the newest order) that have no shipment record.
{{ config(severity='warn') }}
select f.order_id
from {{ ref('fact_sales') }} f
left join {{ ref('fact_shipments') }} s on s.order_id = f.order_id
where f.fulfillment_type = 'ship'
  and f.order_status in ('completed', 'shipped', 'returned')
  and f.order_ts < (select max(order_ts) from {{ ref('fact_sales') }}) - interval '14 days'
  and s.order_id is null
group by f.order_id
