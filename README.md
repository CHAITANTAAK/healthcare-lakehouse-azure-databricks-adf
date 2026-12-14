# Healthcare Lakehouse - Azure ADF + Databricks + Delta Lake

End-to-end Healthcare Lakehouse using Medallion Architecture (Bronze → Silver → Gold).

## Architecture
ADLS Gen2 (Landing / Bronze) → Databricks PySpark (Bronze / Silver / Gold) → ADF Orchestration (Master Pipeline) → Gold Star Schema (Power BI Ready)

## Sources
- EMR Files (Multiple Hospital Source Systems) - ADLS
- REST API - Hospital API → Landing
- On-Prem SQL Server - SHIR → Landing

## Key Features
- Medallion Architecture with Delta Lake + Unity Catalog
- Master Pipeline PL_MASTER_HEALTHCARE with Databricks Jobs
- Incremental Load using Watermark + MERGE (Proven: Only new rows loaded)
- Optimization: OPTIMIZE + ZORDER + VACUUM
- Star Schema: dim_patient, fact_transactions, fact_claims

## Tech Stack
Azure Data Factory, Databricks, PySpark, SQL, Delta Lake, ADLS Gen2, Unity Catalog, Star Schema

## Folders
- `/databricks/` - Notebooks (Bronze, Silver, Gold, Incremental, Optimization)
- `/adf/` - ADF Pipeline JSONs
- `/screenshots/` - Pipeline + Debug + Incremental Proof

## Sample Data
Sample data in `/sample_data/` is synthetic, fake data for schema reference only. No real patient data is uploaded for privacy.

## 🚀 New Update - Kafka / Event Hubs Streaming + Auto Loader (Dec 14, 2026)

### Streaming Pipeline
- **06_Kafka_Producer_Python** - Kafka Producer sends 10 patient vitals (patient_id, heart_rate, spo2, timestamp) to Event Hub `eh-patient-vitals` via Kafka protocol (port 9093, SASL_SSL).
- **07_Kafka_Streaming_Bronze** - Event Hub Consumer reads vitals using `EventHubConsumerClient`, finite `receive_batch` for ADF Job, writes to `healthcare_dev.bronze.patient_vitals_stream`.
- **08_Silver_Vitals** - Silver cleaning + flagging: `heart_rate > 100` OR `spo2 < 95` = HIGH, else NORMAL. Writes to `healthcare_dev.silver.patient_vitals_clean`. Result: 2 HIGH, 8 NORMAL.
- **09_AutoLoader_Lab_Reports** - Auto Loader (CloudFiles) from ADLS `landing_lab_reports` to `healthcare_dev.bronze.lab_reports_autoloader`. Result: 6 rows.

### Jobs Added
- `JOB_Streaming_Consumer` - Runs 07 notebook
- `JOB_Silver_Vitals` - Runs 08 notebook
- `JOB_AutoLoader_Lab` - Runs 09 notebook

### ADF Master Pipeline Updated
- `PL_MASTER_HEALTHCARE` now includes: Bronze EMR + Streaming Consumer + Silver Vitals + AutoLoader Lab + PL_SILVER + PL_GOLD + WEB_Send_Success_Mail
- Trigger: `TRG_Daily_Master_2AM` - Daily 2 AM, Status: Started
- Alert: `ALERT_Master_Pipeline_Failed` - Email on failure via Action Group `AG_Healthcare_Alert`
- Latest Run: 14 Dec 2026, 1:38 PM - **Succeeded** (12m 24s)

### Architecture
ADLS (Bronze) -> Databricks (Silver) -> Databricks (Gold Star Schema) | Kafka/Event Hubs -> Bronze Vitals -> Silver Vitals | ADLS Landing Lab Reports -> Auto Loader -> Bronze Lab Reports | ADF Orchestration + Monitoring + Email Alerts
