{# SCD2 integrity: for one business key, version ranges must not overlap and exactly one version is current. #}
{% test scd2_no_overlap(model, column_name, valid_from='valid_from', valid_to='valid_to') %}
with v as (
    select {{ column_name }} as bk, {{ valid_from }} as vf, {{ valid_to }} as vt,
           lead({{ valid_from }}) over (partition by {{ column_name }} order by {{ valid_from }}) as next_vf
    from {{ model }}
)
select bk, 'overlap or gap' as problem from v where next_vf is not null and next_vf <> vt
union all
select bk, 'not exactly one open version' from v group by bk having sum(case when vt = timestamp '9999-12-31' then 1 else 0 end) <> 1
{% endtest %}
