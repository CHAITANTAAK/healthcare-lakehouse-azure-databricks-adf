# Databricks notebook source
df = spark.read.option("header", "true").option("inferSchema", "true").csv("abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/landing/onprem_patients/patients_onprem.csv")

from pyspark.sql.functions import current_timestamp
df = df.withColumn("load_timestamp", current_timestamp())

df.write.format("delta").mode("overwrite").saveAsTable("healthcare_dev.bronze.onprem_patients")

display(spark.sql("SELECT COUNT(*) AS cnt FROM healthcare_dev.bronze.onprem_patients"))
display(spark.sql("SELECT * FROM healthcare_dev.bronze.onprem_patients"))