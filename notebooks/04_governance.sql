-- Databricks notebook source
-- Governance: one-time declarative setup, applied outside the data job.
-- Access is granted at the gold layer only, sensitive columns are masked
-- by policy rather than by making copies, and lineage is captured
-- automatically by Unity Catalog.

USE CATALOG healthcare;

GRANT USE CATALOG ON CATALOG healthcare TO `account users`;
GRANT USE SCHEMA, SELECT ON SCHEMA healthcare.gold TO `account users`;

-- COMMAND ----------

COMMENT ON TABLE gold.provider_city_summary IS 'Encounter volume and cost by provider city. Sources: encounters (CSV) + providers (SQL Server).';

-- COMMAND ----------

-- mask patient city unless the reader is an admin
CREATE OR REPLACE FUNCTION silver.hide_city(city STRING)
RETURN CASE WHEN is_account_group_member('admins') THEN city ELSE 'REDACTED' END;

ALTER TABLE silver.patients ALTER COLUMN city DROP MASK;
ALTER TABLE silver.patients ALTER COLUMN city SET MASK silver.hide_city;

-- COMMAND ----------

-- monitoring: what did the last run pick up, per source
WITH ranked AS (
  SELECT source, rows_written, run_ts,
         row_number() OVER (PARTITION BY source ORDER BY run_ts DESC) AS rn
  FROM ops.run_log
  WHERE layer = 'bronze'
)
SELECT source,
       max(CASE WHEN rn = 2 THEN rows_written END) AS before_rows,
       max(CASE WHEN rn = 1 THEN rows_written END) AS after_rows,
       max(CASE WHEN rn = 1 THEN rows_written END)
         - max(CASE WHEN rn = 2 THEN rows_written END) AS new_rows
FROM ranked
GROUP BY source
ORDER BY source;
