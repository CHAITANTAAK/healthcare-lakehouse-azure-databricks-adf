# Databricks notebook source
# MAGIC %sql
# MAGIC SELECT COUNT(*) AS hosa_dept_count FROM parquet.`abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/hospitala/departments`;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS hosb_dept_count FROM parquet.`abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/hospitalb/departments`;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM parquet.`abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/hospitala/departments` LIMIT 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM parquet.`abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/hospitalb/departments` LIMIT 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW dept_quality AS
# MAGIC SELECT *,
# MAGIC   CASE WHEN DeptID IS NULL OR Name IS NULL THEN TRUE ELSE FALSE END AS is_quarantined
# MAGIC FROM (
# MAGIC   SELECT CONCAT(DeptID, '-', 'hosa') AS Dept_Key, DeptID, Name, 'hosa' AS datasource
# MAGIC   FROM parquet.`abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/hospitala/departments`
# MAGIC   UNION ALL
# MAGIC   SELECT CONCAT(DeptID, '-', 'hosb') AS Dept_Key, DeptID, Name, 'hosb' AS datasource
# MAGIC   FROM parquet.`abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/hospitalb/departments`
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS healthcare_dev.silver.departments (
# MAGIC   Dept_Key STRING,
# MAGIC   DeptID STRING,
# MAGIC   Name STRING,
# MAGIC   datasource STRING,
# MAGIC   is_quarantined BOOLEAN,
# MAGIC   inserted_date TIMESTAMP,
# MAGIC   modified_date TIMESTAMP,
# MAGIC   is_current BOOLEAN
# MAGIC ) USING DELTA

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO healthcare_dev.silver.departments AS target
# MAGIC USING dept_quality AS source
# MAGIC ON target.Dept_Key = source.Dept_Key AND target.is_current = true
# MAGIC WHEN MATCHED AND (
# MAGIC   target.Name <> source.Name OR
# MAGIC   target.is_quarantined <> source.is_quarantined
# MAGIC )
# MAGIC THEN UPDATE SET target.is_current = false, target.modified_date = current_timestamp()
# MAGIC WHEN NOT MATCHED
# MAGIC THEN INSERT (Dept_Key, DeptID, Name, datasource, is_quarantined, inserted_date, modified_date, is_current)
# MAGIC VALUES (source.Dept_Key, source.DeptID, source.Name, source.datasource, source.is_quarantined, current_timestamp(), current_timestamp(), true)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT datasource, COUNT(*) AS cnt FROM healthcare_dev.silver.departments WHERE is_current = true GROUP BY datasource;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS quarantined FROM healthcare_dev.silver.departments WHERE is_quarantined = true;