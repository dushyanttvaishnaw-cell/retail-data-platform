{{ config(post_hook=["{{ ensure_index('order_id') }}"]) }}

-- Latest version of each order from the sales API. Duplicated documents and older versions
-- (e.g. an order later marked returned) collapse to one row. Channel/currency/email are standardised.
with parsed as (
    select
        raw_id,
        order_id,
        payload,
        _ingested_at,
        {{ parse_timestamp('source_updated_at') }} as source_updated_at
    from {{ source('raw', 'sales_orders') }}
    where order_id is not null
),

ranked as (
    select *, row_number() over (partition by order_id order by source_updated_at desc, raw_id desc) as version_rank,
           count(*) over (partition by order_id) as versions_received
    from parsed
)

select
    order_id,
    {{ parse_timestamp("payload->>'order_ts'") }} as order_ts,
    {{ parse_timestamp("payload->>'order_ts'") }}::date as order_date,
    nullif(lower(trim(payload->'customer'->>'email')), '') as customer_email,
    nullif(trim(payload->'customer'->>'ecommerce_customer_id'), '') as ecommerce_customer_id,
    case regexp_replace(lower(trim(payload->>'channel')), '[^a-z]', '_', 'g')
        when 'mobile' then 'mobile_app'
        else regexp_replace(lower(trim(payload->>'channel')), '[^a-z]', '_', 'g')
    end as channel,
    upper(trim(payload->>'currency')) as currency,
    lower(trim(payload->>'fulfillment_type')) as fulfillment_type,
    upper(nullif(trim(payload->>'ship_from_warehouse'), '')) as ship_from_warehouse,
    lower(trim(payload->>'status')) as order_status,
    payload->'lines' as lines_json,
    source_updated_at,
    versions_received,
    _ingested_at
from ranked
where version_rank = 1
