# Databricks notebook source
dbutils.fs.ls("abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/claims/")

# COMMAND ----------

dbutils.fs.ls("abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/claims/hospital1/")

# COMMAND ----------

dbutils.fs.ls("abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/claims/hospital2/")

# COMMAND ----------

dbutils.fs.ls("abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/cpt_codes/")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS claims_h1 FROM parquet.`abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/claims/hospital1/hospital1_claim_data.parquet`;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS claims_h2 FROM parquet.`abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/claims/hospital2/hospital2_claim_data.parquet`;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS cpt_count FROM parquet.`abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/cpt_codes/cptcodes.parquet`;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM parquet.`abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/claims/hospital1/hospital1_claim_data.parquet` LIMIT 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM parquet.`abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/cpt_codes/cptcodes.parquet` LIMIT 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW claims_quality AS
# MAGIC SELECT *,
# MAGIC   CASE WHEN ClaimID IS NULL OR PatientID IS NULL THEN TRUE ELSE FALSE END AS is_quarantined
# MAGIC FROM (
# MAGIC   SELECT CONCAT(ClaimID, '-', 'hospital1') AS Claim_Key, ClaimID, TransactionID, PatientID, EncounterID, ProviderID, DeptID,
# MAGIC   CAST(ServiceDate AS DATE) AS ServiceDate, CAST(ClaimDate AS DATE) AS ClaimDate, PayorID,
# MAGIC   CAST(ClaimAmount AS DECIMAL(18,2)) AS ClaimAmount, CAST(PaidAmount AS DECIMAL(18,2)) AS PaidAmount,
# MAGIC   ClaimStatus, PayorType, CAST(Deductible AS DECIMAL(18,2)) AS Deductible, CAST(Coinsurance AS DECIMAL(18,2)) AS Coinsurance, CAST(Copay AS DECIMAL(18,2)) AS Copay,
# MAGIC   CAST(InsertDate AS TIMESTAMP) AS InsertDate, CAST(ModifiedDate AS TIMESTAMP) AS ModifiedDate, 'hospital1' AS datasource
# MAGIC   FROM parquet.`abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/claims/hospital1/hospital1_claim_data.parquet`
# MAGIC   UNION ALL
# MAGIC   SELECT CONCAT(ClaimID, '-', 'hospital2') AS Claim_Key, ClaimID, TransactionID, PatientID, EncounterID, ProviderID, DeptID,
# MAGIC   CAST(ServiceDate AS DATE) AS ServiceDate, CAST(ClaimDate AS DATE) AS ClaimDate, PayorID,
# MAGIC   CAST(ClaimAmount AS DECIMAL(18,2)) AS ClaimAmount, CAST(PaidAmount AS DECIMAL(18,2)) AS PaidAmount,
# MAGIC   ClaimStatus, PayorType, CAST(Deductible AS DECIMAL(18,2)) AS Deductible, CAST(Coinsurance AS DECIMAL(18,2)) AS Coinsurance, CAST(Copay AS DECIMAL(18,2)) AS Copay,
# MAGIC   CAST(InsertDate AS TIMESTAMP) AS InsertDate, CAST(ModifiedDate AS TIMESTAMP) AS ModifiedDate, 'hospital2' AS datasource
# MAGIC   FROM parquet.`abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/claims/hospital2/hospital2_claim_data.parquet`
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS healthcare_dev.silver.claims (
# MAGIC   Claim_Key STRING,
# MAGIC   ClaimID STRING,
# MAGIC   TransactionID STRING,
# MAGIC   PatientID STRING,
# MAGIC   EncounterID STRING,
# MAGIC   ProviderID STRING,
# MAGIC   DeptID STRING,
# MAGIC   ServiceDate DATE,
# MAGIC   ClaimDate DATE,
# MAGIC   PayorID STRING,
# MAGIC   ClaimAmount DECIMAL(18,2),
# MAGIC   PaidAmount DECIMAL(18,2),
# MAGIC   ClaimStatus STRING,
# MAGIC   PayorType STRING,
# MAGIC   Deductible DECIMAL(18,2),
# MAGIC   Coinsurance DECIMAL(18,2),
# MAGIC   Copay DECIMAL(18,2),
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
# MAGIC CREATE OR REPLACE TEMP VIEW claims_quality AS
# MAGIC SELECT *,
# MAGIC   CASE WHEN ClaimID IS NULL OR PatientID IS NULL THEN TRUE ELSE FALSE END AS is_quarantined
# MAGIC FROM (
# MAGIC   SELECT CONCAT(ClaimID, '-', 'hospital1') AS Claim_Key, ClaimID, TransactionID, PatientID, EncounterID, ProviderID, DeptID,
# MAGIC   COALESCE(TRY_TO_DATE(CAST(ServiceDate AS STRING), 'yyyy-MM-dd'), TRY_TO_DATE(CAST(ServiceDate AS STRING), 'dd-MM-yyyy')) AS ServiceDate,
# MAGIC   COALESCE(TRY_TO_DATE(CAST(ClaimDate AS STRING), 'yyyy-MM-dd'), TRY_TO_DATE(CAST(ClaimDate AS STRING), 'dd-MM-yyyy')) AS ClaimDate,
# MAGIC   PayorID,
# MAGIC   CAST(ClaimAmount AS DECIMAL(18,2)) AS ClaimAmount, CAST(PaidAmount AS DECIMAL(18,2)) AS PaidAmount,
# MAGIC   ClaimStatus, PayorType, CAST(Deductible AS DECIMAL(18,2)) AS Deductible, CAST(Coinsurance AS DECIMAL(18,2)) AS Coinsurance, CAST(Copay AS DECIMAL(18,2)) AS Copay,
# MAGIC   COALESCE(TRY_TO_TIMESTAMP(CAST(InsertDate AS STRING), 'yyyy-MM-dd'), TRY_TO_TIMESTAMP(CAST(InsertDate AS STRING), 'dd-MM-yyyy')) AS InsertDate,
# MAGIC   COALESCE(TRY_TO_TIMESTAMP(CAST(ModifiedDate AS STRING), 'yyyy-MM-dd'), TRY_TO_TIMESTAMP(CAST(ModifiedDate AS STRING), 'dd-MM-yyyy')) AS ModifiedDate,
# MAGIC   'hospital1' AS datasource
# MAGIC   FROM parquet.`abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/claims/hospital1/hospital1_claim_data.parquet`
# MAGIC   UNION ALL
# MAGIC   SELECT CONCAT(ClaimID, '-', 'hospital2') AS Claim_Key, ClaimID, TransactionID, PatientID, EncounterID, ProviderID, DeptID,
# MAGIC   COALESCE(TRY_TO_DATE(CAST(ServiceDate AS STRING), 'yyyy-MM-dd'), TRY_TO_DATE(CAST(ServiceDate AS STRING), 'dd-MM-yyyy')) AS ServiceDate,
# MAGIC   COALESCE(TRY_TO_DATE(CAST(ClaimDate AS STRING), 'yyyy-MM-dd'), TRY_TO_DATE(CAST(ClaimDate AS STRING), 'dd-MM-yyyy')) AS ClaimDate,
# MAGIC   PayorID,
# MAGIC   CAST(ClaimAmount AS DECIMAL(18,2)) AS ClaimAmount, CAST(PaidAmount AS DECIMAL(18,2)) AS PaidAmount,
# MAGIC   ClaimStatus, PayorType, CAST(Deductible AS DECIMAL(18,2)) AS Deductible, CAST(Coinsurance AS DECIMAL(18,2)) AS Coinsurance, CAST(Copay AS DECIMAL(18,2)) AS Copay,
# MAGIC   COALESCE(TRY_TO_TIMESTAMP(CAST(InsertDate AS STRING), 'yyyy-MM-dd'), TRY_TO_TIMESTAMP(CAST(InsertDate AS STRING), 'dd-MM-yyyy')) AS InsertDate,
# MAGIC   COALESCE(TRY_TO_TIMESTAMP(CAST(ModifiedDate AS STRING), 'yyyy-MM-dd'), TRY_TO_TIMESTAMP(CAST(ModifiedDate AS STRING), 'dd-MM-yyyy')) AS ModifiedDate,
# MAGIC   'hospital2' AS datasource
# MAGIC   FROM parquet.`abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/claims/hospital2/hospital2_claim_data.parquet`
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT datasource, COUNT(*) AS cnt FROM healthcare_dev.silver.claims WHERE is_current = true GROUP BY datasource;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS total_claims FROM healthcare_dev.silver.claims;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS quality_count FROM claims_quality;

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO healthcare_dev.silver.claims AS target
# MAGIC USING claims_quality AS source
# MAGIC ON target.Claim_Key = source.Claim_Key AND target.is_current = true
# MAGIC WHEN MATCHED AND (
# MAGIC   target.ClaimStatus <> source.ClaimStatus OR
# MAGIC   target.ClaimAmount <> source.ClaimAmount OR
# MAGIC   target.PaidAmount <> source.PaidAmount OR
# MAGIC   target.ModifiedDate <> source.ModifiedDate OR
# MAGIC   target.is_quarantined <> source.is_quarantined
# MAGIC )
# MAGIC THEN UPDATE SET target.is_current = false, target.modified_date = current_timestamp()
# MAGIC WHEN NOT MATCHED
# MAGIC THEN INSERT (Claim_Key, ClaimID, TransactionID, PatientID, EncounterID, ProviderID, DeptID, ServiceDate, ClaimDate, PayorID, ClaimAmount, PaidAmount, ClaimStatus, PayorType, Deductible, Coinsurance, Copay, InsertDate, ModifiedDate, datasource, is_quarantined, inserted_date, modified_date, is_current)
# MAGIC VALUES (source.Claim_Key, source.ClaimID, source.TransactionID, source.PatientID, source.EncounterID, source.ProviderID, source.DeptID, source.ServiceDate, source.ClaimDate, source.PayorID, source.ClaimAmount, source.PaidAmount, source.ClaimStatus, source.PayorType, source.Deductible, source.Coinsurance, source.Copay, source.InsertDate, source.ModifiedDate, source.datasource, source.is_quarantined, current_timestamp(), current_timestamp(), true)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS total_claims FROM healthcare_dev.silver.claims;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS total_cpt FROM healthcare_dev.silver.cpt_codes;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TEMP VIEW cpt_quality AS
# MAGIC SELECT *,
# MAGIC   CASE WHEN CPT_Codes IS NULL THEN TRUE ELSE FALSE END AS is_quarantined
# MAGIC FROM parquet.`abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze/cpt_codes/cptcodes.parquet`

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS healthcare_dev.silver.cpt_codes (
# MAGIC   Procedure_Code_Category STRING,
# MAGIC   CPT_Codes STRING,
# MAGIC   Procedure_Code_Descriptions STRING,
# MAGIC   Code_Status STRING,
# MAGIC   is_quarantined BOOLEAN,
# MAGIC   inserted_date TIMESTAMP,
# MAGIC   modified_date TIMESTAMP,
# MAGIC   is_current BOOLEAN
# MAGIC ) USING DELTA

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO healthcare_dev.silver.cpt_codes AS target
# MAGIC USING cpt_quality AS source
# MAGIC ON target.CPT_Codes = source.CPT_Codes AND target.is_current = true
# MAGIC WHEN MATCHED AND (
# MAGIC   target.Procedure_Code_Descriptions <> source.Procedure_Code_Descriptions OR
# MAGIC   target.Code_Status <> source.Code_Status
# MAGIC )
# MAGIC THEN UPDATE SET target.is_current = false, target.modified_date = current_timestamp()
# MAGIC WHEN NOT MATCHED
# MAGIC THEN INSERT (Procedure_Code_Category, CPT_Codes, Procedure_Code_Descriptions, Code_Status, is_quarantined, inserted_date, modified_date, is_current)
# MAGIC VALUES (source.Procedure_Code_Category, source.CPT_Codes, source.Procedure_Code_Descriptions, source.Code_Status, source.is_quarantined, current_timestamp(), current_timestamp(), true)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS total_cpt FROM healthcare_dev.silver.cpt_codes WHERE is_current = true;