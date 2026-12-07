{{ config(post_hook=["{{ ensure_pk('warehouse_key') }}", "{{ ensure_index('warehouse_code') }}"]) }}

select {{ surrogate_key(['warehouse_code']) }} as warehouse_key, warehouse_code, warehouse_name, city, state, region
from {{ ref('warehouses') }}
union all
select -1, 'N/A', 'Not applicable (pickup / marketplace)', null, null, null
