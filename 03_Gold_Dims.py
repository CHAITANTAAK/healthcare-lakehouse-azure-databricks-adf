# Databricks notebook source
# MAGIC %sql
# MAGIC -- =====================================================
# MAGIC -- 03_Gold_Dims : Dim_Provider + Dim_Department + Dim_CPT
# MAGIC -- Source: Silver (clean, current)
# MAGIC -- Target: Gold (Star Schema, Power BI ready)
# MAGIC -- =====================================================
# MAGIC
# MAGIC -- 1. Dim Provider - 55 rows
# MAGIC CREATE OR REPLACE TABLE healthcare_dev.gold.dim_provider AS
# MAGIC SELECT
# MAGIC   ProviderID,
# MAGIC   FirstName,
# MAGIC   LastName,
# MAGIC   Specialization,
# MAGIC   DeptID,
# MAGIC   NPI,
# MAGIC   datasource,
# MAGIC   CURRENT_TIMESTAMP() AS load_timestamp
# MAGIC FROM healthcare_dev.silver.providers
# MAGIC WHERE is_quarantined = false;
# MAGIC
# MAGIC -- 2. Dim Department - 40 rows
# MAGIC CREATE OR REPLACE TABLE healthcare_dev.gold.dim_department AS
# MAGIC SELECT
# MAGIC   DeptID,
# MAGIC   Name AS DepartmentName,
# MAGIC   datasource,
# MAGIC   CURRENT_TIMESTAMP() AS load_timestamp
# MAGIC FROM healthcare_dev.silver.departments
# MAGIC WHERE is_quarantined = false;
# MAGIC
# MAGIC -- 3. Dim CPT - 1161 rows
# MAGIC -- 3. Dim CPT - 1161 rows (FIXED - no datasource column in silver.cpt_codes)
# MAGIC CREATE OR REPLACE TABLE healthcare_dev.gold.dim_cpt AS
# MAGIC SELECT
# MAGIC   CPT_Codes AS CPTCode,
# MAGIC   Procedure_Code_Descriptions AS ProcedureDescription,
# MAGIC   Code_Status AS CodeStatus,
# MAGIC   'CPT' AS datasource,
# MAGIC   CURRENT_TIMESTAMP() AS load_timestamp
# MAGIC FROM healthcare_dev.silver.cpt_codes
# MAGIC WHERE is_quarantined = false;
# MAGIC
# MAGIC -- Validation
# MAGIC SELECT 'dim_provider' AS table_name, COUNT(*) AS cnt FROM healthcare_dev.gold.dim_provider
# MAGIC UNION ALL
# MAGIC SELECT 'dim_department', COUNT(*) FROM healthcare_dev.gold.dim_department
# MAGIC UNION ALL
# MAGIC SELECT 'dim_cpt', COUNT(*) FROM healthcare_dev.gold.dim_cpt;