# Databricks notebook source
# 02_Silver_Patients — Production Notebook for ADF
# ADF will pass run_id, load_date

# 1. Parameters from ADF
dbutils.widgets.text("run_id", "manual_run")
dbutils.widgets.text("load_date", "2026-12-09")
run_id = dbutils.widgets.get("run_id")
load_date = dbutils.widgets.get("load_date")

print(f"Run ID: {run_id}, Load Date: {load_date}")

BRONZE_BASE = "abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/bronze"

# 2. Read Bronze
df_hosa = spark.read.parquet(f"{BRONZE_BASE}/hospitala/patients")
df_hosb = spark.read.parquet(f"{BRONZE_BASE}/hospitalb/patients")

print(f"Bronze HOSA: {df_hosa.count()}, HOSB: {df_hosb.count()}")

df_hosa.createOrReplaceTempView("patients_hosa")
df_hosb.createOrReplaceTempView("patients_hosb")

# COMMAND ----------

# 3. Common Data Model + Quality Checks
spark.sql("""
CREATE OR REPLACE TEMP VIEW cdm_patients AS
SELECT CONCAT(SRC_PatientID, '-', datasource) AS Patient_Key, *
FROM (
    SELECT
        PatientID AS SRC_PatientID,
        FirstName, LastName, MiddleName, SSN, PhoneNumber, Gender, DOB, Address,
        ModifiedDate, 'hosa' AS datasource
    FROM patients_hosa
    UNION ALL
    SELECT
        ID AS SRC_PatientID,
        F_Name AS FirstName, L_Name AS LastName, M_Name AS MiddleName,
        SSN, PhoneNumber, Gender, DOB, Address,
        Updated_Date AS ModifiedDate, 'hosb' AS datasource
    FROM patients_hosb
)
""")

spark.sql("""
CREATE OR REPLACE TEMP VIEW quality_checks AS
SELECT *,
    CASE
        WHEN SRC_PatientID IS NULL OR DOB IS NULL
        OR FirstName IS NULL OR LOWER(FirstName) = 'null' THEN TRUE
        ELSE FALSE
    END AS is_quarantined
FROM cdm_patients
""")

df_qc = spark.sql("SELECT * FROM quality_checks")
print(f"Total CDM: {df_qc.count()}")
print(f"Quarantined: {df_qc.filter('is_quarantined = true').count()}")
df_qc.display()

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS healthcare_dev.silver.patients (
# MAGIC     Patient_Key STRING,
# MAGIC     SRC_PatientID STRING,
# MAGIC     FirstName STRING,
# MAGIC     LastName STRING,
# MAGIC     MiddleName STRING,
# MAGIC     SSN STRING,
# MAGIC     PhoneNumber STRING,
# MAGIC     Gender STRING,
# MAGIC     DOB DATE,
# MAGIC     Address STRING,
# MAGIC     SRC_ModifiedDate TIMESTAMP,
# MAGIC     datasource STRING,
# MAGIC     is_quarantined BOOLEAN,
# MAGIC     inserted_date TIMESTAMP,
# MAGIC     modified_date TIMESTAMP,
# MAGIC     is_current BOOLEAN
# MAGIC ) USING DELTA

# COMMAND ----------

# MAGIC %sql SHOW TABLES IN healthcare_dev.silver;

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO healthcare_dev.silver.patients AS target
# MAGIC USING quality_checks AS source
# MAGIC ON target.Patient_Key = source.Patient_Key
# MAGIC AND target.is_current = true
# MAGIC WHEN MATCHED
# MAGIC AND (
# MAGIC     target.FirstName <> source.FirstName OR
# MAGIC     target.LastName <> source.LastName OR
# MAGIC     target.MiddleName <> source.MiddleName OR
# MAGIC     target.SSN <> source.SSN OR
# MAGIC     target.PhoneNumber <> source.PhoneNumber OR
# MAGIC     target.Gender <> source.Gender OR
# MAGIC     target.DOB <> source.DOB OR
# MAGIC     target.Address <> source.Address OR
# MAGIC     target.SRC_ModifiedDate <> source.ModifiedDate OR
# MAGIC     target.is_quarantined <> source.is_quarantined
# MAGIC )
# MAGIC THEN UPDATE SET
# MAGIC     target.is_current = false,
# MAGIC     target.modified_date = current_timestamp()
# MAGIC WHEN NOT MATCHED
# MAGIC THEN INSERT (
# MAGIC     Patient_Key, SRC_PatientID, FirstName, LastName, MiddleName,
# MAGIC     SSN, PhoneNumber, Gender, DOB, Address, SRC_ModifiedDate,
# MAGIC     datasource, is_quarantined, inserted_date, modified_date, is_current
# MAGIC )
# MAGIC VALUES (
# MAGIC     source.Patient_Key, source.SRC_PatientID, source.FirstName,
# MAGIC     source.LastName, source.MiddleName, source.SSN, source.PhoneNumber,
# MAGIC     source.Gender, source.DOB, source.Address, source.ModifiedDate,
# MAGIC     source.datasource, source.is_quarantined,
# MAGIC     current_timestamp(), current_timestamp(), true
# MAGIC )

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS silver_current FROM healthcare_dev.silver.patients WHERE is_current = true;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS quarantined FROM healthcare_dev.silver.patients WHERE is_quarantined = true;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT datasource, COUNT(*) AS total_patients
# MAGIC FROM healthcare_dev.silver.patients
# MAGIC WHERE is_current = true
# MAGIC GROUP BY datasource;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT datasource, is_quarantined, COUNT(*) AS cnt
# MAGIC FROM healthcare_dev.silver.patients
# MAGIC GROUP BY datasource, is_quarantined;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT Patient_Key, SRC_PatientID, FirstName, LastName, DOB, Address, datasource
# MAGIC FROM healthcare_dev.silver.patients
# MAGIC WHERE is_current = true
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM healthcare_dev.silver.patients
# MAGIC WHERE datasource = 'hosa' AND is_current = true
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM healthcare_dev.silver.patients
# MAGIC WHERE datasource = 'hosb' AND is_current = true
# MAGIC LIMIT 10;