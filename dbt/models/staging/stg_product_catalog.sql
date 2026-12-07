{{ config(post_hook=["{{ ensure_index('sku') }}"]) }}

-- Every distinct catalog row per SKU (one per catalog file the SKU appears in).
-- Category casing is standardised; a missing category is derived from the SKU prefix.
with cleaned as (
    select
        upper(trim(c.product_id)) as product_id,
        upper(trim(c.sku)) as sku,
        trim(c.product_name) as product_name,
        coalesce(
            case lower(trim(c.category))
                when 'electronics' then 'Electronics'
                when 'home & kitchen' then 'Home & Kitchen'
                when 'sports & outdoors' then 'Sports & Outdoors'
                when 'beauty' then 'Beauty'
                when 'toys' then 'Toys'
                when 'office' then 'Office'
            end,
            cc.category
        ) as category,
        nullif(trim(c.category), '') is null as category_was_missing,
        trim(c.subcategory) as subcategory,
        trim(c.brand) as brand,
        upper(trim(c.supplier_id)) as supplier_id,
        {{ to_numeric('c.unit_cost') }}::numeric(12, 2) as unit_cost_usd,
        {{ to_numeric('c.list_price') }}::numeric(12, 2) as list_price_usd,
        {{ parse_timestamp('c.updated_at') }} as source_updated_at,
        c._source_file,
        c.raw_id,
        c._ingested_at
    from {{ source('raw', 'product_catalog') }} c
    left join {{ ref('category_codes') }} cc on cc.sku_prefix = split_part(upper(trim(c.sku)), '-', 1)
    where nullif(trim(c.sku), '') is not null
)

select *
from (
    -- the catalog export repeats some rows: keep one per sku + content
    select *, row_number() over (partition by sku, source_updated_at, list_price_usd, unit_cost_usd order by raw_id) as rn
    from cleaned
) d
where rn = 1
