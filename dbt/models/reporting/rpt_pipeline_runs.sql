select r.run_id, r.pipeline, r.trigger_type, r.status, r.started_at, r.finished_at, r.duration_s, r.error,
       coalesce(sum(t.records_extracted), 0) as records_extracted,
       coalesce(sum(t.records_loaded), 0) as records_loaded,
       coalesce(sum(t.records_rejected), 0) as records_rejected,
       coalesce(sum(t.api_calls), 0) as api_calls
from {{ source('ops', 'pipeline_runs') }} r
left join {{ source('ops', 'task_runs') }} t on t.run_id = r.run_id
group by 1, 2, 3, 4, 5, 6, 7, 8
