-- SCD Type 2 price history per product: catalog prices plus price-update files.
-- Descriptive attributes (name, brand, category) are taken from the newest catalog row (type 1),
-- list price and unit cost are versioned (type 2).
with price_events as (
    select sku, source_updated_at as effective_at, list_price_usd, unit_cost_usd, 'catalog' as price_source
    from {{ ref('stg_product_catalog') }}
    union all
    select sku, effective_date::timestamp, list_price_usd, unit_cost_usd, 'price_update'
    from {{ ref('stg_product_price_updates') }}
    where effective_date is not null and list_price_usd > 0
),

deduped as (
    select distinct on (sku, effective_at) *
    from price_events
    order by sku, effective_at, price_source desc
),

changes as (
    select *, lag(list_price_usd::text || '|' || unit_cost_usd::text) over (partition by sku order by effective_at) as prev_price
    from deduped
),

versions as (
    select *, row_number() over (partition by sku order by effective_at) as version_number
    from changes
    where prev_price is null or prev_price <> list_price_usd::text || '|' || unit_cost_usd::text
),

attributes as (
    select distinct on (sku) sku, product_id, product_name, category, subcategory, brand, supplier_id
    from {{ ref('stg_product_catalog') }}
    order by sku, source_updated_at desc, raw_id desc
)

select
    a.product_id,
    v.sku,
    v.version_number,
    a.product_name,
    a.category,
    a.subcategory,
    a.brand,
    a.supplier_id,
    v.list_price_usd,
    v.unit_cost_usd,
    v.price_source,
    case when v.version_number = 1 then timestamp '1900-01-01' else v.effective_at end as valid_from,
    coalesce(lead(v.effective_at) over (partition by v.sku order by v.effective_at), timestamp '9999-12-31') as valid_to,
    lead(v.effective_at) over (partition by v.sku order by v.effective_at) is null as is_current
from versions v
join attributes a on a.sku = v.sku
