# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE healthcare_dev.gold.fact_claims AS
# MAGIC SELECT
# MAGIC   Claim_Key,
# MAGIC   ClaimID,
# MAGIC   TransactionID,
# MAGIC   PatientID,
# MAGIC   EncounterID,
# MAGIC   ProviderID,
# MAGIC   DeptID,
# MAGIC   ServiceDate,
# MAGIC   ClaimDate,
# MAGIC   PayorID,
# MAGIC   ClaimAmount,
# MAGIC   PaidAmount,
# MAGIC   ClaimStatus,
# MAGIC   PayorType,
# MAGIC   Deductible,
# MAGIC   Coinsurance,
# MAGIC   Copay,
# MAGIC   YEAR(ClaimDate) AS ClaimYear,
# MAGIC   MONTH(ClaimDate) AS ClaimMonth,
# MAGIC   datasource
# MAGIC FROM healthcare_dev.silver.claims
# MAGIC WHERE is_current = true
# MAGIC AND is_quarantined = false

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS fact_claims_count FROM healthcare_dev.gold.fact_claims;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT ClaimStatus, COUNT(*) AS cnt, SUM(ClaimAmount) AS total_claim_amount
# MAGIC FROM healthcare_dev.gold.fact_claims
# MAGIC GROUP BY ClaimStatus;