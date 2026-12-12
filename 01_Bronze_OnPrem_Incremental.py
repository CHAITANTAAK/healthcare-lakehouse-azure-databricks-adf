# Databricks notebook source
from pyspark.sql.functions import col, current_timestamp

watermark = spark.sql("SELECT last_load_timestamp FROM healthcare_dev.audit.watermark WHERE source_name = 'onprem_patients'").collect()[0][0]
print(f"Watermark: {watermark}")

df_landing = spark.read.option("header", "true").option("inferSchema", "true").csv("abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/landing/onprem_patients/patients_onprem.csv")

df_new = df_landing.filter(col("UpdatedAt") > watermark)
print(f"New rows to load: {df_new.count()}")

# ADD load_timestamp to source (this fixes the error)
df_new = df_new.withColumn("load_timestamp", current_timestamp())

df_new.createOrReplaceTempView("new_onprem")

# Explicit columns, NOT SET *
spark.sql("""
MERGE INTO healthcare_dev.bronze.onprem_patients AS target
USING new_onprem AS source
ON target.PatientID = source.PatientID
WHEN MATCHED THEN UPDATE SET
  target.FirstName = source.FirstName,
  target.LastName = source.LastName,
  target.Age = source.Age,
  target.Gender = source.Gender,
  target.City = source.City,
  target.UpdatedAt = source.UpdatedAt,
  target.load_timestamp = source.load_timestamp
WHEN NOT MATCHED THEN INSERT (
  PatientID, FirstName, LastName, Age, Gender, City, UpdatedAt, load_timestamp
) VALUES (
  source.PatientID, source.FirstName, source.LastName, source.Age, source.Gender, source.City, source.UpdatedAt, source.load_timestamp
)
""")

max_updated = df_new.agg({"UpdatedAt": "max"}).collect()[0][0]
spark.sql(f"UPDATE healthcare_dev.audit.watermark SET last_load_timestamp = '{max_updated}', last_load_date = DATE('{max_updated}') WHERE source_name = 'onprem_patients'")

print(f"Watermark updated to: {max_updated}")
display(spark.sql("SELECT COUNT(*) AS bronze_count FROM healthcare_dev.bronze.onprem_patients"))
display(spark.sql("SELECT * FROM healthcare_dev.audit.watermark WHERE source_name = 'onprem_patients'"))

# COMMAND ----------

# MAGIC %sql
# MAGIC UPDATE healthcare_dev.audit.watermark
# MAGIC SET last_load_timestamp = (SELECT MAX(UpdatedAt) FROM healthcare_dev.bronze.onprem_patients),
# MAGIC     last_load_date = (SELECT MAX(DATE(UpdatedAt)) FROM healthcare_dev.bronze.onprem_patients)
# MAGIC WHERE source_name = 'onprem_patients';
# MAGIC
# MAGIC SELECT * FROM healthcare_dev.audit.watermark WHERE source_name = 'onprem_patients';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS bronze_count FROM healthcare_dev.bronze.onprem_patients;
# MAGIC SELECT * FROM healthcare_dev.audit.watermark WHERE source_name = 'onprem_patients';