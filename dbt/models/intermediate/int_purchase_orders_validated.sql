select
    po.*,
    fx.usd_per_unit,
    case
        when po.order_date is null then 'unparseable order date'
        when not exists (select 1 from {{ ref('stg_product_catalog') }} p where p.sku = po.sku) then 'unknown item code'
        when not exists (select 1 from {{ ref('stg_suppliers') }} s where s.supplier_id = po.supplier_id) then 'unknown supplier'
        when po.qty_ordered is null or po.qty_ordered <= 0 then 'non-positive quantity ordered'
        when fx.usd_per_unit is null then 'no fx rate for currency/month'
    end as reject_reason
from {{ ref('stg_purchase_orders') }} po
left join {{ ref('fx_rates') }} fx
    on fx.currency = po.currency and fx.rate_month = date_trunc('month', po.order_date)::date
