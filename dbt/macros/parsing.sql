{# Sources send dates in several formats (ISO, US, DD-Mon-YYYY, YYYYMMDD, YYYY/MM/DD, Excel datetime text).
   These macros turn any of them into a date/timestamp, or NULL when the value cannot be parsed. #}
{% macro parse_date(col) -%}
  (case
    when nullif(trim({{ col }}), '') is null then null
    when trim({{ col }}) ~ '^\d{4}-\d{2}-\d{2}' then to_date(substr(trim({{ col }}), 1, 10), 'YYYY-MM-DD')
    when trim({{ col }}) ~ '^\d{4}/\d{2}/\d{2}' then to_date(substr(trim({{ col }}), 1, 10), 'YYYY/MM/DD')
    when trim({{ col }}) ~ '^\d{1,2}/\d{1,2}/\d{4}' then to_date(split_part(trim({{ col }}), ' ', 1), 'MM/DD/YYYY')
    when trim({{ col }}) ~ '^\d{1,2}-[A-Za-z]{3}-\d{4}$' then to_date(trim({{ col }}), 'DD-Mon-YYYY')
    when trim({{ col }}) ~ '^\d{8}$' then to_date(trim({{ col }}), 'YYYYMMDD')
  end)
{%- endmacro %}

{% macro parse_timestamp(col) -%}
  (case
    when nullif(trim({{ col }}), '') is null then null
    when trim({{ col }}) ~ '^\d{9,11}$' then (to_timestamp(trim({{ col }})::bigint) at time zone 'UTC')
    when trim({{ col }}) ~ '^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}' then replace(replace(trim({{ col }}), 'T', ' '), 'Z', '')::timestamp
    when trim({{ col }}) ~ '^\d{1,2}/\d{1,2}/\d{4} \d{1,2}:\d{2}' then to_timestamp(trim({{ col }}), 'MM/DD/YYYY HH24:MI')::timestamp
    else {{ parse_date(col) }}::timestamp
  end)
{%- endmacro %}

{% macro to_numeric(col) -%}
  (case when trim({{ col }}) ~ '^-?\d+(\.\d+)?$' then trim({{ col }})::numeric end)
{%- endmacro %}
