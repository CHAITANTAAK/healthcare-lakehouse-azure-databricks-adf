# Databricks notebook source
# MAGIC %sql
# MAGIC SELECT COUNT(*) AS hosa_count FROM parquet.`abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/hospitala/transactions`;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS hosb_count FROM parquet.`abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/hospitalb/transactions`;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM parquet.`abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/hospitala/transactions` LIMIT 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM parquet.`abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/hospitalb/transactions` LIMIT 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW trans_quality AS
# MAGIC SELECT *,
# MAGIC   CASE WHEN TransactionID IS NULL OR PatientID IS NULL OR EncounterID IS NULL THEN TRUE ELSE FALSE END AS is_quarantined
# MAGIC FROM (
# MAGIC   SELECT CONCAT(TransactionID, '-', 'hosa') AS Transaction_Key, TransactionID, EncounterID, PatientID, ProviderID, DeptID,
# MAGIC   CAST(VisitDate AS DATE) AS VisitDate, CAST(ServiceDate AS DATE) AS ServiceDate, CAST(PaidDate AS DATE) AS PaidDate,
# MAGIC   VisitType, CAST(Amount AS DECIMAL(18,2)) AS Amount, AmountType, CAST(PaidAmount AS DECIMAL(18,2)) AS PaidAmount,
# MAGIC   ClaimID, PayorID, CAST(ProcedureCode AS STRING) AS ProcedureCode, ICDCode, LineOfBusiness, MedicaidID, MedicareID,
# MAGIC   CAST(InsertDate AS TIMESTAMP) AS InsertDate, CAST(ModifiedDate AS TIMESTAMP) AS ModifiedDate, 'hosa' AS datasource
# MAGIC   FROM parquet.`abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/hospitala/transactions`
# MAGIC   UNION ALL
# MAGIC   SELECT CONCAT(TransactionID, '-', 'hosb') AS Transaction_Key, TransactionID, EncounterID, PatientID, ProviderID, DeptID,
# MAGIC   CAST(VisitDate AS DATE) AS VisitDate, CAST(ServiceDate AS DATE) AS ServiceDate, CAST(PaidDate AS DATE) AS PaidDate,
# MAGIC   VisitType, CAST(Amount AS DECIMAL(18,2)) AS Amount, AmountType, CAST(PaidAmount AS DECIMAL(18,2)) AS PaidAmount,
# MAGIC   ClaimID, PayorID, CAST(ProcedureCode AS STRING) AS ProcedureCode, ICDCode, LineOfBusiness, MedicaidID, MedicareID,
# MAGIC   CAST(InsertDate AS TIMESTAMP) AS InsertDate, CAST(ModifiedDate AS TIMESTAMP) AS ModifiedDate, 'hosb' AS datasource
# MAGIC   FROM parquet.`abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/hospitalb/transactions`
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS healthcare_dev.silver.transactions (
# MAGIC   Transaction_Key STRING,
# MAGIC   TransactionID STRING,
# MAGIC   EncounterID STRING,
# MAGIC   PatientID STRING,
# MAGIC   ProviderID STRING,
# MAGIC   DeptID STRING,
# MAGIC   VisitDate DATE,
# MAGIC   ServiceDate DATE,
# MAGIC   PaidDate DATE,
# MAGIC   VisitType STRING,
# MAGIC   Amount DECIMAL(18,2),
# MAGIC   AmountType STRING,
# MAGIC   PaidAmount DECIMAL(18,2),
# MAGIC   ClaimID STRING,
# MAGIC   PayorID STRING,
# MAGIC   ProcedureCode STRING,
# MAGIC   ICDCode STRING,
# MAGIC   LineOfBusiness STRING,
# MAGIC   MedicaidID STRING,
# MAGIC   MedicareID STRING,
# MAGIC   InsertDate TIMESTAMP,
# MAGIC   ModifiedDate TIMESTAMP,
# MAGIC   datasource STRING,
# MAGIC   is_quarantined BOOLEAN,
# MAGIC   inserted_date TIMESTAMP,
# MAGIC   modified_date TIMESTAMP,
# MAGIC   is_current BOOLEAN
# MAGIC ) USING DELTA

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO healthcare_dev.silver.transactions AS target
# MAGIC USING trans_quality AS source
# MAGIC ON target.Transaction_Key = source.Transaction_Key AND target.is_current = true
# MAGIC WHEN MATCHED AND (
# MAGIC   target.Amount <> source.Amount OR
# MAGIC   target.PaidAmount <> source.PaidAmount OR
# MAGIC   target.VisitDate <> source.VisitDate OR
# MAGIC   target.ServiceDate <> source.ServiceDate OR
# MAGIC   target.PaidDate <> source.PaidDate OR
# MAGIC   target.VisitType <> source.VisitType OR
# MAGIC   target.ClaimID <> source.ClaimID OR
# MAGIC   target.is_quarantined <> source.is_quarantined
# MAGIC )
# MAGIC THEN UPDATE SET target.is_current = false, target.modified_date = current_timestamp()
# MAGIC WHEN NOT MATCHED
# MAGIC THEN INSERT (Transaction_Key, TransactionID, EncounterID, PatientID, ProviderID, DeptID, VisitDate, ServiceDate, PaidDate, VisitType, Amount, AmountType, PaidAmount, ClaimID, PayorID, ProcedureCode, ICDCode, LineOfBusiness, MedicaidID, MedicareID, InsertDate, ModifiedDate, datasource, is_quarantined, inserted_date, modified_date, is_current)
# MAGIC VALUES (source.Transaction_Key, source.TransactionID, source.EncounterID, source.PatientID, source.ProviderID, source.DeptID, source.VisitDate, source.ServiceDate, source.PaidDate, source.VisitType, source.Amount, source.AmountType, source.PaidAmount, source.ClaimID, source.PayorID, source.ProcedureCode, source.ICDCode, source.LineOfBusiness, source.MedicaidID, source.MedicareID, source.InsertDate, source.ModifiedDate, source.datasource, source.is_quarantined, current_timestamp(), current_timestamp(), true)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT datasource, COUNT(*) AS cnt FROM healthcare_dev.silver.transactions WHERE is_current = true GROUP BY datasource;