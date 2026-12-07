-- Customer dimension, SCD Type 2 (one row per version). Duplicate CRM records are merged
-- into their master customer by identity resolution before versioning.
{{ config(post_hook=["{{ ensure_pk('customer_key') }}", "{{ ensure_index('customer_id, valid_from, valid_to') }}"]) }}

select
    {{ surrogate_key(['customer_id', 'valid_from']) }} as customer_key,
    customer_id,
    version_number,
    first_name,
    last_name,
    first_name || ' ' || last_name as customer_name,
    email,
    phone_digits,
    city,
    state,
    region,
    segment,
    created_at as customer_since,
    valid_from,
    valid_to,
    is_current,
    coalesce(d.merged_ids, 0) as merged_duplicate_ids
from {{ ref('int_customer_versions') }} v
left join (
    select master_customer_id, count(*) as merged_ids
    from {{ ref('int_customer_identity') }}
    where customer_id <> master_customer_id
    group by master_customer_id
) d on d.master_customer_id = v.customer_id
union all
select -1, 'GUEST', 0, null, null, 'Guest / unresolved', null, null, null, null, 'Unknown', 'Unknown', null,
       timestamp '1900-01-01', timestamp '9999-12-31', true, 0
