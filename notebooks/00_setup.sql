-- Databricks notebook source
-- One-time setup: catalog, schemas, volumes, and the SQL Server connection.
-- Safe to rerun.

CREATE CATALOG IF NOT EXISTS healthcare;
CREATE SCHEMA IF NOT EXISTS healthcare.bronze;
CREATE SCHEMA IF NOT EXISTS healthcare.silver;
CREATE SCHEMA IF NOT EXISTS healthcare.gold;
CREATE SCHEMA IF NOT EXISTS healthcare.ops;
CREATE VOLUME IF NOT EXISTS healthcare.bronze.landing;
CREATE VOLUME IF NOT EXISTS healthcare.ops.config;

-- COMMAND ----------

-- Lakehouse Federation connection to Azure SQL Database.
-- Replace the placeholders with your own values. In production these
-- belong in a secret scope, not in code.

CREATE CONNECTION IF NOT EXISTS azsql TYPE sqlserver
OPTIONS (host '<your-server>.database.windows.net', port '1433',
         user '<sql-username>', password '<sql-password>');

CREATE FOREIGN CATALOG IF NOT EXISTS azsql_refs
USING CONNECTION azsql OPTIONS (database '<your-database>');

-- COMMAND ----------

-- Connectivity test: run this before building anything else
SELECT * FROM azsql_refs.dbo.providers LIMIT 5;
