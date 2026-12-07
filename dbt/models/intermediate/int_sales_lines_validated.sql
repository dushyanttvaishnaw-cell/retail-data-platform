-- Order lines with customer resolution and business-rule validation.
-- Lines that break a rule get a reject_reason and go to quarantine instead of the fact table.
with lines as (
    select l.*, o.customer_email, o.ecommerce_customer_id, o.channel, o.fulfillment_type, o.ship_from_warehouse,
           o.order_status, o.source_updated_at
    from {{ ref('stg_sales_order_lines') }} l
    join {{ ref('stg_sales_orders') }} o on o.order_id = l.order_id
),

by_email as (
    select email, min(master_customer_id) as master_customer_id
    from {{ ref('int_customer_identity') }}
    where email is not null
    group by email
),

resolved as (
    select
        l.*,
        coalesce(e.master_customer_id, i.master_customer_id) as customer_id,
        case when e.master_customer_id is not null then 'email'
             when i.master_customer_id is not null then 'ecommerce_id'
             else 'unresolved' end as customer_match_method
    from lines l
    left join by_email e on e.email = l.customer_email
    left join {{ ref('int_customer_identity') }} i on i.ecommerce_customer_id = l.ecommerce_customer_id
)

select
    r.*,
    fx.usd_per_unit,
    case
        when r.order_ts is null then 'unparseable order timestamp'
        when r.order_date > current_date then 'order date in the future'
        when not exists (select 1 from {{ ref('stg_product_catalog') }} p where p.sku = r.sku) then 'unknown sku'
        when r.quantity is null or r.quantity <= 0 then 'non-positive quantity'
        when r.unit_price_local is null or r.unit_price_local < 0 then 'invalid unit price'
        when fx.usd_per_unit is null then 'no fx rate for currency/month'
    end as reject_reason
from resolved r
left join {{ ref('fx_rates') }} fx
    on fx.currency = r.currency and fx.rate_month = date_trunc('month', r.order_date)::date
