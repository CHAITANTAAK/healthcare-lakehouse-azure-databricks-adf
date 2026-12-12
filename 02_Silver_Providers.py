# Databricks notebook source
# MAGIC %sql
# MAGIC SELECT COUNT(*) AS hosa_count FROM parquet.`abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/hospitala/providers`;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS hosb_count FROM parquet.`abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/hospitalb/providers`;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM parquet.`abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/hospitala/providers` LIMIT 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM parquet.`abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/hospitalb/providers` LIMIT 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW provider_quality AS
# MAGIC SELECT *,
# MAGIC   CASE WHEN ProviderID IS NULL OR FirstName IS NULL THEN TRUE ELSE FALSE END AS is_quarantined
# MAGIC FROM (
# MAGIC   SELECT CONCAT(ProviderID, '-', 'hosa') AS Provider_Key, ProviderID, FirstName, LastName, Specialization, DeptID, NPI, 'hosa' AS datasource
# MAGIC   FROM parquet.`abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/hospitala/providers`
# MAGIC   UNION ALL
# MAGIC   SELECT CONCAT(ProviderID, '-', 'hosb') AS Provider_Key, ProviderID, FirstName, LastName, Specialization, DeptID, NPI, 'hosb' AS datasource
# MAGIC   FROM parquet.`abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/hospitalb/providers`
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS healthcare_dev.silver.providers (
# MAGIC   Provider_Key STRING,
# MAGIC   ProviderID STRING,
# MAGIC   FirstName STRING,
# MAGIC   LastName STRING,
# MAGIC   Specialization STRING,
# MAGIC   DeptID STRING,
# MAGIC   NPI STRING,
# MAGIC   datasource STRING,
# MAGIC   is_quarantined BOOLEAN,
# MAGIC   inserted_date TIMESTAMP,
# MAGIC   modified_date TIMESTAMP,
# MAGIC   is_current BOOLEAN
# MAGIC ) USING DELTA

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO healthcare_dev.silver.providers AS target
# MAGIC USING provider_quality AS source
# MAGIC ON target.Provider_Key = source.Provider_Key AND target.is_current = true
# MAGIC WHEN MATCHED AND (
# MAGIC   target.FirstName <> source.FirstName OR
# MAGIC   target.LastName <> source.LastName OR
# MAGIC   target.Specialization <> source.Specialization OR
# MAGIC   target.DeptID <> source.DeptID OR
# MAGIC   target.NPI <> source.NPI OR
# MAGIC   target.is_quarantined <> source.is_quarantined
# MAGIC )
# MAGIC THEN UPDATE SET target.is_current = false, target.modified_date = current_timestamp()
# MAGIC WHEN NOT MATCHED
# MAGIC THEN INSERT (Provider_Key, ProviderID, FirstName, LastName, Specialization, DeptID, NPI, datasource, is_quarantined, inserted_date, modified_date, is_current)
# MAGIC VALUES (source.Provider_Key, source.ProviderID, source.FirstName, source.LastName, source.Specialization, source.DeptID, source.NPI, source.datasource, source.is_quarantined, current_timestamp(), current_timestamp(), true)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT datasource, COUNT(*) AS cnt FROM healthcare_dev.silver.providers WHERE is_current = true GROUP BY datasource;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS quarantined FROM healthcare_dev.silver.providers WHERE is_quarantined = true;