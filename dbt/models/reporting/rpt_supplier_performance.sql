select
    s.supplier_id,
    s.supplier_name,
    s.country,
    s.quoted_lead_time_days,
    count(*) as purchase_orders,
    sum(po.po_amount_usd) as spend_usd,
    count(*) filter (where po.received_date is not null) as received_pos,
    round(avg(case when po.is_on_time then 1.0 when po.is_on_time = false then 0.0 end), 4) as on_time_rate,
    round(avg(po.actual_lead_time_days), 1) as avg_actual_lead_time_days,
    round(avg(po.days_late) filter (where po.days_late > 0), 1) as avg_days_late_when_late,
    round(sum(po.qty_received)::numeric / nullif(sum(po.qty_ordered) filter (where po.received_date is not null), 0), 4) as fill_rate
from {{ ref('fact_purchase_orders') }} po
join {{ ref('dim_supplier') }} s on s.supplier_key = po.supplier_key
group by 1, 2, 3, 4
