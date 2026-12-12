# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS healthcare_dev.audit;
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS healthcare_dev.audit.watermark (
# MAGIC   source_name STRING,
# MAGIC   last_load_timestamp TIMESTAMP,
# MAGIC   last_load_date DATE
# MAGIC )
# MAGIC USING DELTA;
# MAGIC
# MAGIC -- Initial watermark values - set to yesterday, so next load picks up today's data
# MAGIC INSERT INTO healthcare_dev.audit.watermark VALUES
# MAGIC   ('onprem_patients', '2026-12-11 00:00:00', '2026-12-11'),
# MAGIC   ('api_users', '2026-12-11 00:00:00', '2026-12-11'),
# MAGIC   ('emr_patients', '2026-12-11 00:00:00', '2026-12-11');
# MAGIC
# MAGIC SELECT * FROM healthcare_dev.audit.watermark;