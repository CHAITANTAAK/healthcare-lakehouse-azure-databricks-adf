# Databricks notebook source
display(dbutils.fs.ls(
    "abfss://healthcare@healthcareadls26.dfs.core.windows.net/gold/"
))

# COMMAND ----------

from pyspark.sql import functions as F

base = "abfss://healthcare@healthcareadls26.dfs.core.windows.net"

a_tx = (spark.read.format("delta")
        .load(f"{base}/silver/hospital_a/transactions")
        .withColumn("Hospital", F.lit("Hospital A")))

b_tx = (spark.read.format("delta")
        .load(f"{base}/silver/hospital_b/transactions")
        .withColumn("Hospital", F.lit("Hospital B")))

all_transactions = a_tx.unionByName(b_tx)

a_depts = (spark.read.format("delta")
           .load(f"{base}/silver/hospital_a/departments")
           .select("DeptID", F.col("Name").alias("DepartmentName"))
           .withColumn("Hospital", F.lit("Hospital A")))

b_depts = (spark.read.format("delta")
           .load(f"{base}/silver/hospital_b/departments")
           .select("DeptID", F.col("Name").alias("DepartmentName"))
           .withColumn("Hospital", F.lit("Hospital B")))

all_departments = a_depts.unionByName(b_depts)

gold_report = (
    all_transactions
    .withColumn("VisitMonth", F.date_format("VisitDate", "yyyy-MM"))
    .join(all_departments, ["Hospital", "DeptID"], "left")
    .groupBy("Hospital", "VisitMonth", "DeptID", "DepartmentName", "VisitType")
    .agg(
        F.count("*").alias("TransactionCount"),
        F.sum("Amount").alias("TotalBilledAmount"),
        F.sum("PaidAmount").alias("TotalPaidAmount"),
        F.sum(F.when(F.col("ProviderMatchStatus") == "UNMATCHED_PROVIDER_ID", 1)
              .otherwise(0)).alias("UnmatchedProviderTransactions")
    )
)

print("Report groups:", gold_report.count())
print("Transactions represented:",
      gold_report.agg(F.sum("TransactionCount")).first()[0])
gold_report.orderBy("Hospital", "VisitMonth", "DeptID").show(20, truncate=False)

# COMMAND ----------

report_path = f"{base}/gold/hospital_monthly_department_summary"

gold_report.write.format("delta") \
    .mode("overwrite") \
    .save(report_path)

saved_gold = spark.read.format("delta").load(report_path)

print("Saved report groups:", saved_gold.count())
print("Transactions represented:",
      saved_gold.agg(F.sum("TransactionCount")).first()[0])
print("Unmatched provider transactions:",
      saved_gold.agg(F.sum("UnmatchedProviderTransactions")).first()[0])

# COMMAND ----------

display(spark.read.format("delta").load(
    "abfss://healthcare@healthcareadls26.dfs.core.windows.net/silver/hospital_a/departments"
))

# COMMAND ----------

from pyspark.sql import functions as F

base = "abfss://healthcare@healthcareadls26.dfs.core.windows.net"

sql_silver = spark.read.format("delta").load(
    f"{base}/silver/sql_source/transactions"
)

sql_gold_preview = (
    sql_silver
    .withColumn("SourceSystem", F.lit("AzureSQL"))
    .withColumn("VisitMonth", F.date_format("VisitDate", "yyyy-MM"))
    .groupBy("SourceSystem", "VisitMonth")
    .agg(
        F.count("*").alias("TransactionCount"),
        F.sum("Amount").alias("TotalAmount"),
        F.max("ModifiedDate").alias("LatestSourceModifiedDate")
    )
)

display(sql_gold_preview)

# COMMAND ----------

gold_path = f"{base}/gold/sql_source/transaction_month_summary"

sql_gold_preview.write.format("delta") \
    .mode("overwrite") \
    .save(gold_path)

saved_sql_gold = spark.read.format("delta").load(gold_path)
display(saved_sql_gold)