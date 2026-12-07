{{ config(post_hook=["{{ ensure_pk('supplier_key') }}", "{{ ensure_index('supplier_id') }}"]) }}

select
    {{ surrogate_key(['supplier_id']) }} as supplier_key,
    supplier_id,
    supplier_name,
    country,
    lead_time_days as quoted_lead_time_days,
    payment_terms,
    rating
from {{ ref('stg_suppliers') }}
union all
select -1, 'UNKNOWN', 'Unknown supplier', null, null, null, null
