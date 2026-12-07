{{ config(post_hook=["{{ ensure_index('order_id') }}"]) }}

-- Latest record per tracking number. Each carrier formats timestamps differently
-- (ISO-8601, US text, Unix epoch); parse_timestamp handles all three.
with cleaned as (
    select
        upper(trim(tracking_number)) as tracking_number,
        carrier,
        upper(trim(payload->>'order_id')) as order_id,
        upper(nullif(trim(payload->>'origin_warehouse'), '')) as origin_warehouse,
        {{ parse_timestamp("payload->>'shipped_at'") }} as shipped_at,
        {{ parse_timestamp("payload->>'delivered_at'") }} as delivered_at,
        {{ parse_date("payload->>'promised_date'") }} as promised_date,
        lower(trim(payload->>'status')) as shipment_status,
        payload->'destination'->>'city' as destination_city,
        upper(payload->'destination'->>'state') as destination_state,
        {{ to_numeric("payload->'cost'->>'amount'") }}::numeric(10, 2) as shipping_cost,
        upper(payload->'cost'->>'currency') as shipping_currency,
        {{ to_numeric("payload->>'weight_kg'") }}::numeric(8, 2) as weight_kg,
        _source_file,
        raw_id,
        _ingested_at
    from {{ source('raw', 'shipments') }}
)

select *
from (
    select *, row_number() over (partition by tracking_number order by delivered_at desc nulls last, _ingested_at desc, raw_id desc) as rn,
              count(*) over (partition by tracking_number) as records_received
    from cleaned
) d
where rn = 1
