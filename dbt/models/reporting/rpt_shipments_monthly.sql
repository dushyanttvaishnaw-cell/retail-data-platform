select
    to_char(s.shipped_at, 'YYYY-MM') as year_month,
    s.carrier,
    count(*) as shipments,
    count(*) filter (where s.delivered_at is not null) as delivered,
    round(avg(case when s.is_on_time then 1.0 when s.is_on_time = false then 0.0 end), 4) as on_time_rate,
    round(avg(s.transit_days), 2) as avg_transit_days,
    sum(s.shipping_cost_usd) as shipping_cost_usd
from {{ ref('fact_shipments') }} s
group by 1, 2
