select
    to_char(po.order_date, 'YYYY-MM') as year_month,
    count(*) as purchase_orders,
    sum(po.po_amount_usd) as spend_usd,
    count(*) filter (where po.po_status = 'Open') as open_pos,
    count(*) filter (where po.po_status = 'Cancelled') as cancelled_pos,
    round(avg(case when po.is_on_time then 1.0 when po.is_on_time = false then 0.0 end), 4) as on_time_rate,
    round(avg(po.actual_lead_time_days), 1) as avg_lead_time_days
from {{ ref('fact_purchase_orders') }} po
group by 1
