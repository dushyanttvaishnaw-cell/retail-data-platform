select
    s.*,
    case
        when s.shipped_at is null then 'unparseable shipped timestamp'
        when not exists (select 1 from {{ ref('stg_sales_orders') }} o where o.order_id = s.order_id) then 'order does not exist'
        when s.delivered_at < s.shipped_at then 'delivered before shipped'
    end as reject_reason
from {{ ref('stg_shipments') }} s
