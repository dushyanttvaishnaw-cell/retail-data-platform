{# Post-hooks that add primary keys, foreign keys and indexes to mart tables.
   They are idempotent (check the catalog first) so they work for incremental models too.
   Constraints and indexes are left unnamed so Postgres picks a free name; dbt's table swap
   briefly keeps a backup table whose index names would otherwise clash. #}
{% macro ensure_pk(col) -%}
do $$ begin
  if not exists (select 1 from pg_index where indrelid = '{{ this }}'::regclass and indisprimary) then
    alter table {{ this }} add primary key ({{ col }});
  end if;
end $$;
{%- endmacro %}

{% macro ensure_fk(col, ref_relation, ref_col) -%}
do $$ begin
  if not exists (
      select 1 from pg_constraint c
      join pg_attribute a on a.attrelid = c.conrelid and a.attnum = any(c.conkey)
      where c.contype = 'f' and c.conrelid = '{{ this }}'::regclass
        and c.confrelid = '{{ ref_relation }}'::regclass and a.attname = '{{ col }}') then
    alter table {{ this }} add foreign key ({{ col }}) references {{ ref_relation }} ({{ ref_col }});
  end if;
end $$;
{%- endmacro %}

{% macro ensure_index(cols) -%}
do $$ begin
  -- skip views (staging can be built as views for the benchmark comparison)
  if (select relkind from pg_class where oid = '{{ this }}'::regclass) = 'r'
     and not exists (select 1 from pg_indexes where schemaname = '{{ this.schema }}' and tablename = '{{ this.identifier }}'
                     and indexdef like '%({{ cols }})') then
    create index on {{ this }} ({{ cols }});
  end if;
end $$;
{%- endmacro %}
