{{ config(post_hook=["{{ ensure_pk('date_key') }}"]) }}

select
    {{ date_key('d') }} as date_key,
    d::date as full_date,
    extract(year from d)::int as year,
    extract(quarter from d)::int as quarter,
    'Q' || extract(quarter from d)::int as quarter_label,
    extract(month from d)::int as month,
    to_char(d, 'Mon') as month_short,
    to_char(d, 'Month') as month_name,
    to_char(d, 'YYYY-MM') as year_month,
    extract(isodow from d)::int as day_of_week,
    trim(to_char(d, 'Day')) as day_name,
    extract(isodow from d) in (6, 7) as is_weekend,
    extract(week from d)::int as iso_week,
    date_trunc('month', d)::date as month_start
from generate_series(date '2024-01-01', date '2027-12-31', interval '1 day') as d
