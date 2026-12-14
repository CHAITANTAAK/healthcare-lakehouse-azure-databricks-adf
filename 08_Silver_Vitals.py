# Databricks notebook source
df = spark.table("healthcare_dev.bronze.patient_vitals_stream")
from pyspark.sql.functions import when, col
df_silver = df.withColumn("alert_flag", when(col("heart_rate") > 100, "HIGH").otherwise("NORMAL"))
df_silver.write.format("delta").mode("append").saveAsTable("healthcare_dev.silver.patient_vitals_clean")
print("Silver done")
df_silver.show()