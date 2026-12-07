-- Identity resolution: the CRM contains the same person under more than one customer_id
-- (re-registrations). Records sharing a normalised email resolve to the oldest customer_id.
with latest as (
    select *
    from (
        select *, row_number() over (partition by customer_id order by updated_at desc) as rn
        from {{ ref('stg_crm_customers') }}
    ) c
    where rn = 1
)

select
    customer_id,
    email,
    created_at,
    first_value(customer_id) over (partition by coalesce(email, customer_id) order by created_at, customer_id) as master_customer_id,
    -- the e-commerce platform id carries the same number as the CRM id (ECOM-001234 = C001234)
    'ECOM-' || lpad(substr(customer_id, 2), 6, '0') as ecommerce_customer_id
from latest
