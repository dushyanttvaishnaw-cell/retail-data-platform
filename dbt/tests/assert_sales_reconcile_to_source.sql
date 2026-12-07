-- Reconciliation: every staged order line is either in fact_sales or in quarantine, and the
-- local-currency gross amount of the loaded lines matches the source exactly.
with source_lines as (
    select count(*) as n, sum(quantity * unit_price_local) as gross_local
    from {{ ref('int_sales_lines_validated') }} where reject_reason is null
),
fact as (
    select count(*) as n, sum(quantity * unit_price_local) as gross_local from {{ ref('fact_sales') }}
),
quarantined as (select count(*) as n from {{ ref('q_sales_lines') }}),
staged as (select count(*) as n from {{ ref('stg_sales_order_lines') }})
select *
from source_lines, fact, quarantined, staged
where fact.n <> source_lines.n
   or fact.gross_local <> source_lines.gross_local
   or fact.n + quarantined.n <> staged.n
