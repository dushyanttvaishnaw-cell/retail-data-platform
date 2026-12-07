-- Sample analytical queries against the star schema (schema: marts). All business data is simulated.

-- 1. Monthly net revenue, margin and average order value
select d.year_month,
       sum(f.net_amount_usd) as net_revenue,
       round(sum(f.gross_margin_usd) / nullif(sum(f.net_amount_usd), 0), 4) as margin_pct,
       round(sum(f.net_amount_usd) / count(distinct f.order_id), 2) as avg_order_value
from marts.fact_sales f
join marts.dim_date d on d.date_key = f.order_date_key
where f.is_recognized_revenue
group by 1 order by 1;

-- 2. SCD Type 2 in action: revenue by the region a customer lived in AT ORDER TIME vs where they live now
select c_then.region as region_at_order_time, c_now.region as current_region, sum(f.net_amount_usd) as net_revenue
from marts.fact_sales f
join marts.dim_customer c_then on c_then.customer_key = f.customer_key
join marts.dim_customer c_now on c_now.customer_id = c_then.customer_id and c_now.is_current
where f.is_recognized_revenue and c_then.region <> c_now.region
group by 1, 2 order by 3 desc;

-- 3. Price changes (SCD2 on dim_product): units sold before and after each SKU's June price change
select p.sku, p.version_number, p.list_price_usd, p.valid_from, sum(f.quantity) as units
from marts.dim_product p
left join marts.fact_sales f on f.product_key = p.product_key and f.is_recognized_revenue
where p.sku in (select sku from marts.dim_product where version_number > 1 limit 5)
group by 1, 2, 3, 4 order by 1, 2;

-- 4. Latest month-end inventory below reorder point, by warehouse
select w.warehouse_code, count(*) as skus_below_reorder, sum(i.inventory_value_usd) as value_at_risk
from marts.fact_inventory i
join marts.dim_warehouse w on w.warehouse_key = i.warehouse_key
where i.snapshot_date = (select max(snapshot_date) from marts.fact_inventory) and i.is_below_reorder_point
group by 1 order by 2 desc;

-- 5. Supplier scorecard: on-time rate, lead time vs quoted, fill rate
select s.supplier_id, s.supplier_name, count(*) as pos,
       round(avg(case when po.is_on_time then 1.0 when not po.is_on_time then 0.0 end), 3) as on_time_rate,
       round(avg(po.actual_lead_time_days), 1) as actual_lead_days, s.quoted_lead_time_days,
       round(sum(po.qty_received)::numeric / nullif(sum(po.qty_ordered) filter (where po.received_date is not null), 0), 3) as fill_rate
from marts.fact_purchase_orders po
join marts.dim_supplier s on s.supplier_key = po.supplier_key
group by s.supplier_id, s.supplier_name, s.quoted_lead_time_days
having count(*) >= 20
order by on_time_rate asc limit 10;

-- 6. Carrier performance: on-time delivery and transit time by month
select to_char(shipped_at, 'YYYY-MM') as month, carrier, count(*) as shipments,
       round(avg(case when is_on_time then 1.0 when not is_on_time then 0.0 end), 3) as on_time_rate,
       round(avg(transit_days), 2) as avg_transit_days
from marts.fact_shipments group by 1, 2 order by 1, 2;

-- 7. Order-to-delivery cycle: days from order to delivery for shipped orders
select f.channel, round(avg(extract(epoch from (s.delivered_at - f.order_ts)) / 86400), 2) as avg_days_order_to_door
from (select distinct on (order_id) order_id, order_ts, channel from marts.fact_sales order by order_id) f
join marts.fact_shipments s on s.order_id = f.order_id
where s.delivered_at is not null
group by 1;

-- 8. Pipeline health: throughput and rejections per ingestion run
select r.run_id, r.status, r.duration_s, sum(t.records_loaded) as loaded, sum(t.records_rejected) as rejected,
       round(60 * sum(t.records_loaded) / nullif(sum(t.duration_s), 0)) as records_per_minute
from ops.pipeline_runs r join ops.task_runs t on t.run_id = r.run_id
where r.pipeline = 'ingestion' group by 1, 2, 3 order by r.run_id;

-- 9. Why were records rejected?
select layer, source, reject_reason, records from quarantine.quarantine_summary order by records desc;
