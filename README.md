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
