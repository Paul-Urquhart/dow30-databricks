# Dow Jones Data Pipeline — Databricks (Bronze / Silver / Gold)

This repository contains the **data engineering pipeline** for an end-to-end Dow Jones Industrial Average (DJIA) analytics project.

The pipeline ingests daily market data from Yahoo Finance, processes it using a layered Bronze–Silver–Gold architecture in Databricks, and produces curated datasets for downstream consumption.

This repository focuses exclusively on **ingestion, transformation, and data modeling**.  
The serving layer (Airflow, VPS, Streamlit dashboard) lives in a separate repository.

> Link to dashboard repository:  https://github.com/Paul-Urquhart/dow30-dashboard

---

## Architecture Overview

Yahoo Finance (yfinance)

↓

Databricks Bronze Layer

↓

Databricks Silver Layer

↓

Databricks Gold Layer

↓

CSV export (Databricks Volumes)


The exported Gold datasets are retrieved by an external VPS and served to the internet via a simple Streamlit dashboard.

---

## Notebook Overview

The pipeline is implemented as a sequence of Databricks notebooks, each with a clearly defined responsibility.

### 00 — Bronze: Initial Load
**`dow30_00_run_once`**

- Performs a one-time historical load (last 90 days)
- Ingests Dow 30 symbols from Yahoo Finance
- Adds ingestion metadata and row-based hashes
- Writes raw data to a managed Delta table

**Key concepts:**
- External API ingestion
- Schema standardisation
- Bronze-layer design

---

### 01 — Bronze: Incremental Updates
**`dow30_01_bronze`**

- Runs daily after market close
- Reads the latest available trading date from Bronze
- Re-ingests a small rolling window to handle late-arriving data
- Uses Delta Lake `MERGE` with row-based hashing for idempotent upserts

**Key concepts:**
- Watermark-based ingestion
- Late data handling
- Idempotent pipelines

---

### 02 — Silver: Transformations
**`dow30_02_silver`**

- Deduplicates Bronze data using ingestion timestamps
- Computes derived metrics:
  - Daily price change
  - Daily percentage return
  - 20-day moving average
- Produces a curated, analytics-ready Silver table

**Key concepts:**
- Window functions
- Time-series transformations
- Bronze → Silver separation

---

### 03 — Gold: Analytics Tables
**`dow30_03_gold`**

Produces business-facing datasets:

- Top 5 daily performers
- Bottom 5 daily performers
- Recent DJIA index trends (last 30 trading days)

Gold tables are designed for **direct consumption** by dashboards or APIs.

---

### 04 — Export: Gold to CSV
**`04_export_gold_to_csv`**

- Exports Gold tables as single-file CSV outputs
- Stores files in Databricks Volumes

> This step exists due to Databricks Community / free-tier limitations.  
> In a production environment, Gold data would typically be written to cloud storage (S3 / ADLS).

---

## Design Decisions & Tradeoffs

- **Yahoo Finance** was chosen as a free, public data source suitable for demonstration purposes
- **Batch recomputation** is used for Silver and Gold due to small data volumes
- **CSV exports** are used to bridge Databricks and the serving layer under free-tier constraints
- **Manual notebook uploads** are required because Databricks Community Edition does not support GitHub integration

Each decision prioritises clarity, realism, and cost-effectiveness.

---

## Future Improvements

- Replace CSV exports with parquet or cloud storage
- Add data quality checks (nulls, volume sanity checks)
- Incremental Silver / Gold hash-based updates 
- Introduce schema enforcement and expectations
- Automate deployment when moving to a paid Databricks tier
