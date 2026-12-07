-- SCD Type 2 versions of each (master) customer, rebuilt from the full raw history.
-- A new version starts only when a tracked attribute changes.
with history as (
    select c.*,
           md5(concat_ws('|', c.first_name, c.last_name, c.email, c.phone_digits, c.city, c.state, c.region, c.segment)) as attr_hash
    from {{ ref('stg_crm_customers') }} c
    join {{ ref('int_customer_identity') }} i on i.customer_id = c.customer_id and i.master_customer_id = c.customer_id
),

changes as (
    select *, lag(attr_hash) over (partition by customer_id order by updated_at) as prev_hash
    from history
),

versions as (
    select *, row_number() over (partition by customer_id order by updated_at) as version_number
    from changes
    where prev_hash is null or prev_hash <> attr_hash
)

select
    customer_id,
    version_number,
    first_name,
    last_name,
    email,
    phone_digits,
    city,
    state,
    region,
    segment,
    created_at,
    -- first version is open from the beginning so early facts always find a match
    case when version_number = 1 then timestamp '1900-01-01' else updated_at end as valid_from,
    coalesce(lead(updated_at) over (partition by customer_id order by updated_at), timestamp '9999-12-31') as valid_to,
    lead(updated_at) over (partition by customer_id order by updated_at) is null as is_current
from versions
