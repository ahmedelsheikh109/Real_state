# 🏡 Real Estate Intelligence Lakehouse

[![Databricks](https://img.shields.io/badge/Databricks-FF3621?style=for-the-badge&logo=databricks&logoColor=white)](#) [![Apache Spark](https://img.shields.io/badge/Apache_Spark-E25A1C?style=for-the-badge&logo=apache-spark&logoColor=white)](#) [![Delta Lake](https://img.shields.io/badge/Delta_Lake-00AAD2?style=for-the-badge&logo=delta-lake&logoColor=white)](#) [![GenAI](https://img.shields.io/badge/GenAI-000000?style=for-the-badge&logo=openai&logoColor=white)](#)

An end-to-end, enterprise-grade Data Lakehouse built on Databricks, designed to process, model, and analyze real estate market data. This project leverages the Medallion Architecture, robust dimensional modeling (Star Schema), and GenAI capabilities via a Text-to-SQL RAG (Retrieval-Augmented Generation) system to empower business users with natural language data querying.

## 🏗️ Architecture Overview
The pipeline processes raw real estate listings, applies complex business logic and data quality checks, and serves a highly optimized Star Schema for BI tools and LLMs. The entire pipeline is orchestrated seamlessly using Databricks LakeFlow.

```mermaid
flowchart LR
    O[(Databricks\nLakeFlow)] -.->|Orchestrates| B
    O -.->|Orchestrates| C
    O -.->|Orchestrates| D

    A[(Raw Data\nParquet)] -->|Auto Loader| B[(Bronze\nRaw Table)]
    B -->|Cleanse, Parse JSON\n& Quarantine Bad Data| C[(Silver\nCleansed Table)]
    C -->|Aggregate & Model\nStar Schema & SCDs| D[(Gold\nData Warehouse)]
    
    subgraph Gold Layer
      direction TB
      D1[Fact_Listings]
      D2[Dim_Location]
      D3[Dim_Profile]
      D4[Dim_Developer]
      D5[Dim_Date]
      
      D1 --> D2
      D1 --> D3
      D1 --> D4
      D1 --> D5
    end
    
    D --> E((Power BI / Dashboards))
    D --> F["🤖 AI Chatbot\n(Streamlit + Langchain\n+ Gemini RAG Text-to-SQL)"]
    
    classDef bronze fill:#cd7f32,stroke:#333,stroke-width:2px,color:#fff;
    classDef silver fill:#c0c0c0,stroke:#333,stroke-width:2px,color:#000;
    classDef gold fill:#ffd700,stroke:#333,stroke-width:2px,color:#000;
    classDef rag fill:#2e8b57,stroke:#333,stroke-width:2px,color:#fff;
    classDef orch fill:#8e44ad,stroke:#333,stroke-width:2px,color:#fff;
    
    class B bronze;
    class C silver;
    class D,D1,D2,D3,D4,D5 gold;
    class F rag;
    class O orch;
```

## ⚙️ Data Pipeline (Medallion Architecture)

### 🥉 Bronze Layer (Raw Ingestion)
- Ingests raw real estate files (flat Parquet/JSON/CSV) into Databricks Volumes.
- Acts as a historical archive with no schema enforcement, ensuring no data is dropped during ingestion.

### 🥈 Silver Layer (Cleansing & Conformed)
- **Incremental Processing**: Reads only new records from Bronze using custom high-water mark control tables.
- **Data Quality & Quarantine**: Implements a dead-letter queue pattern. Properties missing critical data (e.g., Price, Size, or City) are flagged and routed to a quarantine_table, while valid records are processed.
- **Complex Transformations**:
  - Standardizes text and resolves data entry anomalies (e.g., regex replacements for sizes and prices).
  - Normalizes string arrays and parses nested JSON amenities.
  - Imputes missing categorical and numerical data using PySpark Window functions (e.g., imputing Average Down Payment by Developer).
- **Upsert Logic**: Utilizes Delta MERGE to prevent duplicates and maintain a single source of truth per Property_ID.

### 🥇 Gold Layer (Dimensional Modeling)
Transforms the flattened Silver data into a highly performant Star Schema:
- **Fact_Real_Estate_Listings**: An Accumulating Snapshot Fact table tracking property metrics, payment flexibility scores, and milestone dates (Listing vs. Delivery).
- **Dim_Developer (SCD Type 2)**: Tracks historical changes in developer performance, including Market Reputation and Delivery Punctuality, ensuring accurate point-in-time analysis.
- **Dim_Location (SCD Type 1)**: Stores geospatial and neighborhood indexes (Schools, Malls, Transport).
- **Dim_Property_Profile (Junk Dimension)**: Consolidates low-cardinality flags (Has Pool, Has Elevator, Kitchen Type) into a single dimension using MD5 hash surrogate keys to optimize the Fact table size.
- **Dim_Date**: Static Date dimension for robust Time Intelligence in BI tools.

## 🤖 Text-to-SQL RAG (GenAI)
To democratize data access, this project integrates a Text-to-SQL RAG agent querying the Gold Layer.
- **Semantic Layer**: The Gold Star Schema provides clean, clearly named tables and relationships, acting as the perfect context for the LLM.
- **Natural Language Interaction**: Real estate brokers, investors, and analysts can ask complex questions in plain text, such as:
  *"Which developer has the highest payment flexibility score in New Cairo for properties ready to move in 2025?"*
- **Execution**: The RAG system retrieves the schema context, generates an optimized Databricks SQL query, executes it against the SQL Warehouse, and returns the insight seamlessly.

## 🔄 Orchestration with Databricks LakeFlow
The entire pipeline is automated and scheduled using Databricks LakeFlow.
- **Dependency Management**: Ensures Gold tasks only execute upon the successful completion of Bronze and Silver tasks.
- **Idempotency**: Custom control tables guarantee that rerunning a failed job will not process duplicate data.
- **Monitoring & Alerts**: LakeFlow provides native observability, triggering alerts if data fails data quality expectations or if a pipeline step drops.

## 🛠️ Tech Stack
- **Compute & Storage**: Databricks (**Unity Catalog** — `workspace.default` catalog/schema & Volumes), Apache Spark, Delta Lake
- **Orchestration**: Databricks LakeFlow
- **Language**: Python (PySpark), Spark SQL
- **AI/ML**: Databricks GenAI / LangChain (Text-to-SQL RAG)
- **BI**: Power BI / Databricks SQL Dashboards

## 📊 BI Dashboards (Power BI)
Report artifacts are included under [`Power BI Analysis/`](./Power%20BI%20Analysis/) (`project2.pbix` and exported visuals):

### Developer Analysis
![Developer Analysis Dashboard](./Power%20BI%20Analysis/DeveloperAnalysis.png)

### Geographic Analysis
![Geographic Analysis Dashboard](./Power%20BI%20Analysis/Geographic%20Analysis%20.png)

## 📂 Repository Structure

```text
├── bronze/
│   └── bronze.py                      # Auto Loader ingestion from Volume to Delta
├── silver/
│   └── silver.py                      # Cleansing, dedup, quarantine, MERGE & control state
├── gold/
│   ├── date_dim.py                    # Static Date dimension (2010–2035)
│   └── gold.py                        # Star Schema (SCD 0/1/2), Fact & control table
├── rag/
│   ├── app.py                         # Streamlit + LangChain Text-to-SQL RAG app
│   └── run.bat                        # Local Windows launcher (update venv path)
├── Power BI Analysis/
│   ├── project2.pbix                  # Power BI report file
│   ├── DeveloperAnalysis.png
│   └── Geographic Analysis .png
└── README.md
```

## 🚀 How to Run (Prerequisites & Execution Order)

### Prerequisites
- **Databricks Workspace** with **Unity Catalog** enabled and access to the `workspace.default` catalog/schema.
- **Unity Catalog Volume**: Raw Parquet listing files uploaded to `/Volumes/workspace/default/raw_real_estate/` (checkpoint files are managed automatically under `raw_real_estate_checkpoints/`).
- **Python Environment (for RAG app)**: Local Python virtual environment with dependencies used in `rag/app.py` (Streamlit, LangChain, Gemini/Databricks connector credentials).

### Execution Order
1. **Bronze Layer**: Run `bronze/bronze.py` (streams new Parquet files via Auto Loader `trigger(availableNow=True)` into `workspace.default.real_estate_bronze`).
2. **Silver Layer**: Run `silver/silver.py` (reads incrementally via `processing_control`, deduplicates, cleanses, isolates invalid rows into `real_estate_quarantine`, merges valid rows into `real_estate_silver`, and updates the watermark).
3. **Date Dimension**: Run `gold/date_dim.py` once (or when extending date range) to populate `workspace.default.real_estate_dim_date`.
4. **Gold Layer**: Run `gold/gold.py` (updates `dim_developer` [SCD2], `dim_location` [SCD1], `dim_profile` [SCD0], and `fact_listings`, then updates `gold_processing_control`).
5. **Orchestration (Recommended)**: Chain Steps 1, 2, and 4 as dependent tasks in **Databricks LakeFlow / Workflows** with failure alerts enabled.
6. **BI & AI Layer**: Open `Power BI Analysis/project2.pbix` connected to Gold tables, and launch the RAG assistant from `rag/` (`streamlit run app.py`, or update the local venv path in `rag/run.bat`).

## 📋 Delivery & Operational Readiness

| Stage | Key Deliverable | Dependencies | Key Risks & Mitigation | Operational / Handover Check |
|---|---|---|---|---|
| **1. Raw Ingestion (Bronze)** | `real_estate_bronze` + Auto Loader checkpoints | Unity Catalog Volume `raw_real_estate` | Schema drift or duplicate file reads → `addNewColumns` schema evolution + Auto Loader checkpointing | Confirm Auto Loader run succeeds & new files ingested |
| **2. Cleansing & Quality (Silver)** | `real_estate_silver`, `real_estate_quarantine`, `processing_control` | Successful Bronze run | Missing Price/Size/City corrupting analytics → quarantine table with `quarantine_reason` & `quarantine_ts`; rerun safety via control table & `silver_run_id` | Check printed valid vs. quarantined counts & `processing_control` watermark |
| **3. Warehouse Modeling (Gold)** | `real_estate_fact_listings` + 4 dimensions (`dim_developer`, `dim_location`, `dim_profile`, `dim_date`) | Successful Silver run & `date_dim.py` | Losing historical developer changes → SCD Type 2 on `dim_developer` + `gold_processing_control` audit log | Verify `gold_processing_control.run_status = 'SUCCESS'` & `rows_merged` |
| **4. BI, AI & Handover** | Power BI dashboards + Streamlit RAG app + LakeFlow workflow | Gold Star Schema | Non-technical access barriers or silent failures → RAG Text-to-SQL over Gold layer + LakeFlow dependency chaining & alerts | Validate dashboard refresh, test sample natural-language query, confirm alerts |
