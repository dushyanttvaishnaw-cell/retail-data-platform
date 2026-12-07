{{ config(post_hook=["{{ ensure_index('customer_id') }}"]) }}

-- Every distinct version of every CRM customer (raw keeps each extracted version).
with cleaned as (
    select
        upper(trim(customer_id)) as customer_id,
        initcap(lower(trim(first_name))) as first_name,
        initcap(lower(trim(last_name))) as last_name,
        nullif(lower(trim(email)), '') as email,
        nullif(regexp_replace(phone, '[^0-9]', '', 'g'), '') as phone_digits,
        initcap(lower(trim(city))) as city,
        upper(trim(state)) as state,
        initcap(lower(trim(region))) as region,
        initcap(lower(trim(segment))) as segment,
        {{ parse_timestamp('created_at') }} as created_at,
        {{ parse_timestamp('updated_at') }} as updated_at,
        raw_id,
        _ingested_at
    from {{ source('raw', 'crm_customers') }}
    where customer_id is not null
)

select customer_id, first_name, last_name, email, phone_digits, city, state, region, segment,
       created_at, updated_at, raw_id, _ingested_at
from (
    select *, row_number() over (partition by customer_id, updated_at order by raw_id desc) as rn
    from cleaned
) d
where rn = 1
