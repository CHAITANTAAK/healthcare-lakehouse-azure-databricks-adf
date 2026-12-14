# Databricks notebook source
df = spark.readStream.format("cloudFiles").option("cloudFiles.format", "csv").option("header", "true").option("cloudFiles.schemaLocation", "abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/checkpoints/lab_schema").load("abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/landing_lab_reports/")

df.writeStream.format("delta").option("checkpointLocation", "abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/checkpoints/lab_checkpoint").outputMode("append").trigger(availableNow=True).toTable("healthcare_dev.bronze.lab_reports_autoloader")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM healthcare_dev.bronze.lab_reports_autoloader;