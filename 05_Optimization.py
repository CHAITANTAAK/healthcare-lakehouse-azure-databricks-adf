# Databricks notebook source
# MAGIC %sql
# MAGIC DESCRIBE healthcare_dev.gold.fact_transactions;
# MAGIC DESCRIBE healthcare_dev.gold.fact_claims;
# MAGIC DESCRIBE healthcare_dev.gold.dim_patient;

# COMMAND ----------

spark.sql("DESCRIBE healthcare_dev.gold.fact_transactions")
spark.sql("DESCRIBE healthcare_dev.gold.fact_claims")

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE healthcare_dev.gold.fact_transactions;

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE healthcare_dev.gold.fact_transactions ZORDER BY (PatientID);

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE healthcare_dev.gold.fact_claims;

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE healthcare_dev.gold.dim_patient ZORDER BY (PatientID);

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE healthcare_dev.silver.patients ZORDER BY (SRC_PatientID);

# COMMAND ----------

# MAGIC %sql
# MAGIC VACUUM healthcare_dev.gold.fact_transactions RETAIN 168 HOURS;
# MAGIC VACUUM healthcare_dev.gold.fact_claims RETAIN 168 HOURS;