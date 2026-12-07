{{ config(post_hook=["{{ ensure_index('supplier_id') }}"]) }}

-- Latest supplier master row per supplier (the ERP sends the full list in every export).
select *
from (
    select
        upper(trim(supplier_id)) as supplier_id,
        trim(supplier_name) as supplier_name,
        trim(country) as country,
        {{ to_numeric('lead_time_days') }}::int as lead_time_days,
        trim(payment_terms) as payment_terms,
        {{ to_numeric('rating') }}::numeric(3, 1) as rating,
        _ingested_at,
        row_number() over (partition by upper(trim(supplier_id)) order by _ingested_at desc, raw_id desc) as rn
    from {{ source('raw', 'suppliers') }}
    where nullif(trim(supplier_id), '') is not null
) s
where rn = 1
