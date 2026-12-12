# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE healthcare_dev.gold.fact_transactions AS
# MAGIC SELECT
# MAGIC   Transaction_Key,
# MAGIC   TransactionID,
# MAGIC   EncounterID,
# MAGIC   PatientID,
# MAGIC   ProviderID,
# MAGIC   DeptID,
# MAGIC   VisitDate,
# MAGIC   YEAR(VisitDate) AS VisitYear,
# MAGIC   MONTH(VisitDate) AS VisitMonth,
# MAGIC   ServiceDate,
# MAGIC   PaidDate,
# MAGIC   VisitType,
# MAGIC   Amount,
# MAGIC   AmountType,
# MAGIC   PaidAmount,
# MAGIC   ClaimID,
# MAGIC   PayorID,
# MAGIC   ProcedureCode,
# MAGIC   ICDCode,
# MAGIC   LineOfBusiness,
# MAGIC   datasource
# MAGIC FROM healthcare_dev.silver.transactions
# MAGIC WHERE is_current = true
# MAGIC AND is_quarantined = false

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS fact_count FROM healthcare_dev.gold.fact_transactions;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT datasource, COUNT(*) AS cnt, SUM(Amount) AS total_amount, SUM(PaidAmount) AS total_paid
# MAGIC FROM healthcare_dev.gold.fact_transactions
# MAGIC GROUP BY datasource;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM healthcare_dev.gold.fact_transactions LIMIT 5;