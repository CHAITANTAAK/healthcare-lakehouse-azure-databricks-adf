# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE healthcare_dev.gold.dim_patient AS
# MAGIC SELECT
# MAGIC   Patient_Key,
# MAGIC   SRC_PatientID AS PatientID,
# MAGIC   FirstName,
# MAGIC   LastName,
# MAGIC   MiddleName,
# MAGIC   Gender,
# MAGIC   DOB,
# MAGIC   Address,
# MAGIC   datasource,
# MAGIC   inserted_date,
# MAGIC   modified_date
# MAGIC FROM healthcare_dev.silver.patients
# MAGIC WHERE is_current = true
# MAGIC AND is_quarantined = false

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS dim_patient_count FROM healthcare_dev.gold.dim_patient;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT datasource, COUNT(*) AS cnt FROM healthcare_dev.gold.dim_patient GROUP BY datasource;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM healthcare_dev.gold.dim_patient LIMIT 5;