-- Result of every data quality check in the most recent DQ run.
select q.*
from {{ source('ops', 'dq_results') }} q
where q.run_id = (select run_id from {{ source('ops', 'dq_results') }} order by checked_at desc limit 1)
