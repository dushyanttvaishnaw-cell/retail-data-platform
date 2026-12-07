-- Product dimension, SCD Type 2 on price (list price and unit cost are versioned).
{{ config(post_hook=["{{ ensure_pk('product_key') }}", "{{ ensure_index('sku, valid_from, valid_to') }}"]) }}

select
    {{ surrogate_key(['sku', 'valid_from']) }} as product_key,
    product_id,
    sku,
    version_number,
    product_name,
    category,
    subcategory,
    brand,
    supplier_id,
    list_price_usd,
    unit_cost_usd,
    round((list_price_usd - unit_cost_usd) / nullif(list_price_usd, 0), 4) as list_margin_pct,
    price_source,
    valid_from,
    valid_to,
    is_current
from {{ ref('int_product_versions') }}
