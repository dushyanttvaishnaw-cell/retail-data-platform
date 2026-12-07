select
    upper(trim(sku)) as sku,
    {{ to_numeric('new_list_price') }}::numeric(12, 2) as list_price_usd,
    {{ to_numeric('new_unit_cost') }}::numeric(12, 2) as unit_cost_usd,
    {{ parse_date('effective_date') }} as effective_date,
    trim(reason) as reason,
    _source_file,
    raw_id,
    _ingested_at
from {{ source('raw', 'product_price_updates') }}
where nullif(trim(sku), '') is not null
