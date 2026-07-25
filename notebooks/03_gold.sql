-- Databricks notebook source
-- Gold layer: business metrics. Kept as readable SQL on purpose, since
-- business definitions are reviewed and signed off, not generalized.
-- Full rebuilds are deliberate: the aggregates are small and the
-- incremental work already happened upstream.

USE CATALOG healthcare;

-- COMMAND ----------

-- yearly cost and utilization per patient
CREATE OR REPLACE TABLE gold.patient_yearly_cost AS
SELECT p.patient_id, p.gender, year(e.start_ts) AS visit_year,
       count(*) AS visits, round(sum(e.claim_cost), 2) AS total_cost
FROM silver.encounters e
JOIN silver.patients p USING (patient_id)
GROUP BY ALL;

-- COMMAND ----------

-- monthly claim trend
CREATE OR REPLACE TABLE gold.monthly_claims AS
SELECT date_trunc('month', start_ts) AS claim_month,
       count(*) AS encounters, round(sum(claim_cost), 2) AS total_claims
FROM silver.encounters
GROUP BY ALL;

-- COMMAND ----------

-- workload and cost by provider city, joins the SQL Server source
CREATE OR REPLACE TABLE gold.provider_city_summary AS
SELECT pr.city, count(DISTINCT pr.provider_id) AS providers,
       count(*) AS encounters,
       round(sum(e.claim_cost), 2) AS total_cost,
       round(avg(e.claim_cost), 2) AS avg_cost_per_visit
FROM silver.encounters e
JOIN silver.providers pr ON e.provider_id = pr.provider_id
GROUP BY pr.city;
