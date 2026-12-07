{# Use the custom schema name as-is (staging, marts, ...) instead of prefixing the target schema. #}
{% macro generate_schema_name(custom_schema_name, node) -%}
  {%- if custom_schema_name is none -%}{{ target.schema }}{%- else -%}{{ custom_schema_name | trim }}{%- endif -%}
{%- endmacro %}

{# Deterministic BIGINT surrogate key from business columns (first 60 bits of an MD5).
   Deterministic keys survive full rebuilds, so incremental facts keep pointing at valid dimension rows. #}
{% macro surrogate_key(cols) -%}
  ('x' || substr(md5({% for c in cols %}coalesce(cast({{ c }} as text), '~'){% if not loop.last %} || '|' || {% endif %}{% endfor %}), 1, 15))::bit(60)::bigint
{%- endmacro %}

{% macro date_key(col) -%}
  (to_char({{ col }}, 'YYYYMMDD'))::int
{%- endmacro %}
