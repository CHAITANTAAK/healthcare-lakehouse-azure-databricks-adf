# Databricks notebook source
from pyspark.sql.functions import col, current_timestamp, explode, from_json
from pyspark.sql.types import ArrayType, StructType, StructField, StringType, IntegerType

# Read file as text (1 line = whole array)
df_text = spark.read.text("abfss://newhealthcareproject@healthcareadls26.dfs.core.windows.net/landing/api_patients/api_users_2026-12-11.json")

# Define schema for one user
user_schema = ArrayType(StructType([
    StructField("id", IntegerType(), True),
    StructField("name", StringType(), True),
    StructField("username", StringType(), True),
    StructField("email", StringType(), True),
    StructField("phone", StringType(), True),
    StructField("website", StringType(), True),
    StructField("address", StructType([StructField("city", StringType(), True)]), True),
    StructField("company", StructType([StructField("name", StringType(), True)]), True)
]))

# Parse array -> explode to 10 rows
df_parsed = df_text.select(explode(from_json(col("value"), user_schema)).alias("u"))

df_flat = df_parsed.select(
    col("u.id").alias("id"),
    col("u.name").alias("name"),
    col("u.username").alias("username"),
    col("u.email").alias("email"),
    col("u.phone").alias("phone"),
    col("u.website").alias("website"),
    col("u.address.city").alias("address_city"),
    col("u.company.name").alias("company_name"),
    current_timestamp().alias("load_timestamp")
)

df_flat.write.format("delta").mode("overwrite").saveAsTable("healthcare_dev.bronze.api_users")

print("Done")
display(spark.sql("SELECT COUNT(*) AS cnt FROM healthcare_dev.bronze.api_users"))
display(spark.sql("SELECT * FROM healthcare_dev.bronze.api_users LIMIT 5"))