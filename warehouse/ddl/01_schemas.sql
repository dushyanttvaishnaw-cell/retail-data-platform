-- Warehouse schemas (run in the retail_dw database).
--   raw        source data exactly as received, append-only, with ingestion metadata
--   ops        pipeline control and monitoring: runs, watermarks, logs, data quality, quarantine
--   staging / intermediate / marts / snapshots / reporting are created and owned by dbt
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS ops;
