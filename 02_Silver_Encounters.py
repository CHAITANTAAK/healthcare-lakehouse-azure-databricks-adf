# Databricks notebook source
# MAGIC %sql
# MAGIC SELECT COUNT(*) AS hosa_count FROM parquet.`abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/hospitala/encounters`;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS hosb_count FROM parquet.`abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/hospitalb/encounters`;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM parquet.`abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/hospitala/encounters` LIMIT 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM parquet.`abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/hospitala/encounters` LIMIT 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM parquet.`abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/hospitalb/encounters` LIMIT 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW encounter_quality AS
# MAGIC SELECT *,
# MAGIC   CASE WHEN EncounterID IS NULL OR PatientID IS NULL OR EncounterDate IS NULL THEN TRUE ELSE FALSE END AS is_quarantined
# MAGIC FROM (
# MAGIC   SELECT CONCAT(EncounterID, '-', 'hosa') AS Encounter_Key, EncounterID, PatientID,
# MAGIC   CAST(EncounterDate AS DATE) AS EncounterDate,
# MAGIC   EncounterType, ProviderID, DepartmentID, CAST(ProcedureCode AS STRING) AS ProcedureCode,
# MAGIC   CAST(InsertedDate AS TIMESTAMP) AS InsertedDate,
# MAGIC   CAST(ModifiedDate AS TIMESTAMP) AS ModifiedDate,
# MAGIC   'hosa' AS datasource
# MAGIC   FROM parquet.`abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/hospitala/encounters`
# MAGIC   UNION ALL
# MAGIC   SELECT CONCAT(EncounterID, '-', 'hosb') AS Encounter_Key, EncounterID, PatientID,
# MAGIC   CAST(EncounterDate AS DATE) AS EncounterDate,
# MAGIC   EncounterType, ProviderID, DepartmentID, CAST(ProcedureCode AS STRING) AS ProcedureCode,
# MAGIC   CAST(InsertedDate AS TIMESTAMP) AS InsertedDate,
# MAGIC   CAST(ModifiedDate AS TIMESTAMP) AS ModifiedDate,
# MAGIC   'hosb' AS datasource
# MAGIC   FROM parquet.`abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/hospitalb/encounters`
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS healthcare_dev.silver.encounters (
# MAGIC   Encounter_Key STRING,
# MAGIC   EncounterID STRING,
# MAGIC   PatientID STRING,
# MAGIC   EncounterDate DATE,
# MAGIC   EncounterType STRING,
# MAGIC   ProviderID STRING,
# MAGIC   DepartmentID STRING,
# MAGIC   ProcedureCode STRING,
# MAGIC   InsertedDate TIMESTAMP,
# MAGIC   ModifiedDate TIMESTAMP,
# MAGIC   datasource STRING,
# MAGIC   is_quarantined BOOLEAN,
# MAGIC   inserted_date TIMESTAMP,
# MAGIC   modified_date TIMESTAMP,
# MAGIC   is_current BOOLEAN
# MAGIC ) USING DELTA

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO healthcare_dev.silver.encounters AS target
# MAGIC USING encounter_quality AS source
# MAGIC ON target.Encounter_Key = source.Encounter_Key AND target.is_current = true
# MAGIC WHEN MATCHED AND (
# MAGIC   target.PatientID <> source.PatientID OR
# MAGIC   target.EncounterDate <> source.EncounterDate OR
# MAGIC   target.EncounterType <> source.EncounterType OR
# MAGIC   target.ProviderID <> source.ProviderID OR
# MAGIC   target.DepartmentID <> source.DepartmentID OR
# MAGIC   target.ProcedureCode <> source.ProcedureCode OR
# MAGIC   target.ModifiedDate <> source.ModifiedDate OR
# MAGIC   target.is_quarantined <> source.is_quarantined
# MAGIC )
# MAGIC THEN UPDATE SET target.is_current = false, target.modified_date = current_timestamp()
# MAGIC WHEN NOT MATCHED
# MAGIC THEN INSERT (Encounter_Key, EncounterID, PatientID, EncounterDate, EncounterType, ProviderID, DepartmentID, ProcedureCode, InsertedDate, ModifiedDate, datasource, is_quarantined, inserted_date, modified_date, is_current)
# MAGIC VALUES (source.Encounter_Key, source.EncounterID, source.PatientID, source.EncounterDate, source.EncounterType, source.ProviderID, source.DepartmentID, source.ProcedureCode, source.InsertedDate, source.ModifiedDate, source.datasource, source.is_quarantined, current_timestamp(), current_timestamp(), true)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT datasource, COUNT(*) AS cnt FROM healthcare_dev.silver.encounters WHERE is_current = true GROUP BY datasource;