# OmniStream: E-Commerce Medallion Clickstream Analytics Pipeline

OmniStream is a **production-grade, end-to-end Data Engineering pipeline** demonstrating standard enterprise design patterns for clickstream processing. It leverages a **Medallion Architecture** to ingest, cleanse, enrich, and model high-velocity user behavior events, writing them to a central Data Warehouse and serving them to a business intelligence dashboard.

This project is built **local-first** using Docker Compose for 100% self-contained execution (perfect for recruiters to run in a single command), while retaining full compatibility to toggle to **GCP (Google Cloud Storage & BigQuery)** with a single environment variable.

---

## 🏗️ System Architecture

```mermaid
flowchart TD
    subgraph Ingestion ["1. Data Generation"]
        A[E-Commerce Session Simulator] -->|Raw Clickstream JSON| B[Landing Zone /data/raw]
    end

    subgraph Orchestration ["2. Workflow Orchestration (Apache Airflow)"]
        direction TB
        B1[generate_clickstream_events] --> B2[check_raw_data_sensor]
        B2 --> B3[spark_bronze_ingestion]
        B3 --> B4[spark_silver_cleansing]
        B4 --> B5[spark_gold_modeling_and_load]
        B5 --> B6[validate_warehouse_loads]
    end

    subgraph Lakehouse ["3. PySpark Medallion Lakehouse Processing"]
        direction LR
        C1[(Bronze Lakehouse: Raw Parquet + Metadata)]
        C2[(Silver Lakehouse: Clean & Enriched Parquet)]
        C3[(Gold Lakehouse: Analytical Star Schema)]
    end

    subgraph Storage ["4. OLAP Serving Layer"]
        D1[(PostgreSQL Warehouse - Local)]
        D2[(Google BigQuery - Cloud GCP)]
    end

    subgraph Presentation ["5. Business Intelligence"]
        E[Vibrant Streamlit Dashboard]
    end

    %% Flow connections
    B3 -.->|Submit| C1
    B4 -.->|Submit| C2
    B5 -.->|Submit| C3
    
    C3 -->|Write Truncate| D1
    C3 -->|Write Truncate| D2
    
    D1 -->|Query| E
    D2 -->|Query| E

    classDef airflow fill:#017cee,stroke:#333,stroke-width:1px,color:white;
    classDef spark fill:#e25a1c,stroke:#333,stroke-width:1px,color:white;
    classDef pg fill:#336791,stroke:#333,stroke-width:1px,color:white;
    classDef sl fill:#ff4b4b,stroke:#333,stroke-width:1px,color:white;
    
    class B1,B2,B6 airflow;
    class B3,B4,B5,C1,C2,C3 spark;
    class D1,D2 pg;
    class E sl;
```

---

## 🛠️ Tech Stack & Key Core Skills

- **Apache Spark (PySpark)**: Distributed large-scale ETL engine. Handles schema validation, deduplication, regex user-agent parsing, IP-prefix lookups, and daily partition loads natively (avoiding weak `toPandas()` anti-patterns).
- **Apache Airflow 2.8+**: Manages task dependencies, SLA backfills, data quality sensors, and post-load database assertions.
- **Docker Compose**: Packs the Airflow backend, PostgreSQL OLAP warehouse, and Streamlit dashboard into isolated, network-connected containers.
- **SQLAlchemy & PostgreSQL**: Local analytics data warehouse utilizing indices to support highly performant queries.
- **Google BigQuery & Cloud Storage (GCS)**: Production cloud target option.
- **Streamlit & Plotly**: Rich analytical business intelligence dashboard featuring conversion funnels, category sales shares, session bounce rates, and geographic revenue distributions.
- **Data Quality & Observability Framework**: Strictly enforces schemas, audits null rates, evaluates anomalous metrics, and outputs structured JSON metadata metrics reports for observability.

---

## 📂 Medallion Architecture Breakdown

### 🥉 Bronze Layer: Ingestion (`spark/jobs/bronze_ingest.py`)
Reads daily raw clickstream JSON logs. Enriches records with ingestion metadata (`_ingested_at` processing timestamp and `_source_file` origin path) and converts them into optimized, compressed **Parquet files** partitioned by `event_date`.

### 🥈 Silver Layer: Cleanse & Enrich (`spark/jobs/silver_clean.py`)
Performs essential transformations and runs an automated **Data Quality Gate**:
- **Deduplication**: Drops duplicate records based on a unique composite key (`event_id` + `timestamp`).
- **Cleansing**: Discards records with null key fields or negative price values.
- **Regex Parsing**: Extracts `browser` and `operating_system` from raw User-Agent headers.
- **IP Geocoding**: Performs a fast, index-based join with local geography ranges to enrich rows with `country` and `region` attributes.
- **Quality SLA Gate**: Computes the percentage of corrupt/duplicate records. If the failure rate exceeds **15%**, the script automatically logs a detailed `audit.json` report and raises a pipeline-halting exception.

### 🥇 Gold Layer: Analytical Star Schema (`spark/jobs/gold_analytics.py`)
Transforms raw transaction history into high-performance business dimension and aggregation tables:
- `gold_revenue_by_category`: Daily sales count and dollar totals grouped by e-commerce category.
- `gold_conversion_funnel`: Tracks daily conversion drop-off stages (`page_view` -> `product_view` -> `add_to_cart` -> `purchase`) grouped by user device.
- `gold_session_metrics`: Aggregates active sessions, average click actions per session, mean duration, and **bounce rates** (percentage of sessions with exactly 1 interaction).
- `gold_geo_analytics`: Total revenue and active users grouped by country and region.

---

## ⚡ Quick Start: Run Completely Locally (Docker)

To run the entire pipeline, metastore, OLAP database, and BI dashboard, simply clone this repository and spin up Docker Compose:

### 1. Launch the Container Stack
```bash
docker compose up --build -d
```
This command builds and runs three services:
1. **`omnistream_postgres`**: PostgreSQL OLAP database pre-loaded with `db_init.sql` schema structures.
2. **`omnistream_airflow_spark`**: Starts the combined Apache Airflow & PySpark backend, executing on port `8082`.
3. **`omnistream_dashboard`**: Vibrant Streamlit analytical web app running on port `8501`.

### 2. Orchestrate with Airflow
- Visit the Airflow UI: **[http://localhost:8082](http://localhost:8082)**
- Credentials: Username: **`admin`** | Password: **`admin`**
- Toggle the **`omnistream_medallion_pipeline`** DAG to **Active (Unpaused)**.
- Trigger the DAG. Airflow will run the clickstream simulator, process the Medallion layers through Spark, load the Postgres database, and run validation gates!

### 3. View the Analytical Dashboard
- Visit the Streamlit Dashboard: **[http://localhost:8501](http://localhost:8501)**
- Interactive elements allow you to filter records by dates, view sales distribution, inspect conversion drop-offs, and audit bounce rates.

---

## ☁️ Google Cloud Platform (GCP) Deployment

This pipeline is built cloud-native. To run it using GCP Google Cloud Storage (GCS) and Google BigQuery:

1. Place your GCP service account JSON key file at the project root named `service_account.json`.
2. Edit the `.env` configuration file:
   ```env
   WAREHOUSE_TYPE=bigquery
   GCP_PROJECT_ID=your-gcp-project-id
   GCP_DATASET=your_bigquery_dataset_name
   ```
3. When you trigger the Airflow pipeline, PySpark will dynamically bypass the local Postgres database and load the Gold aggregates directly into Google BigQuery, while the Streamlit dashboard queries BigQuery directly.

---

## 📊 Data Model Schema

### `gold_revenue_by_category`
| Column | Type | Description |
|---|---|---|
| `event_date` (PK) | `DATE` | Date of events |
| `category` (PK) | `VARCHAR` | E-commerce product category |
| `total_revenue` | `DECIMAL` | Total dollars processed |
| `sales_count` | `INTEGER` | Number of successful purchases |
| `unique_purchasers`| `INTEGER` | Count of unique buyers |

### `gold_conversion_funnel`
| Column | Type | Description |
|---|---|---|
| `event_date` (PK) | `DATE` | Date of events |
| `device` (PK) | `VARCHAR` | User device (Desktop, Mobile, Tablet) |
| `sessions_page_view` | `INTEGER` | Count of sessions visiting landing page |
| `sessions_product_view`| `INTEGER` | Count of sessions browsing items |
| `sessions_add_to_cart`| `INTEGER` | Count of sessions adding items to basket |
| `sessions_purchase` | `INTEGER` | Count of sessions checking out successfully |

---

## 📁 Repository Structure

```
DE_proj/
├── README.md                 # Project showcase (this file)
├── docker-compose.yml        # Multi-container local stack orchestrator
├── Dockerfile                # Custom slim container running Airflow + Spark + Java
├── requirements.txt           # Python application dependencies
├── .env.example              # Template environment configurations
├── .env                      # Active local development configurations
├── config/
│   ├── db_init.sql           # Data Warehouse DDL and index builds
│   └── gcp_config.py         # Helper loads GCP service account keys
├── airflow/
│   └── dags/
│       └── medallion_dag.py  # Structured workflow pipeline
├── spark/
│   └── jobs/
│       ├── generator.py      # E-Commerce session clickstream simulator
│       ├── bronze_ingest.py  # Ingestion PySpark job (Bronze)
│       ├── silver_clean.py   # Cleansing, enrichment & DQ PySpark job (Silver)
│       └── gold_analytics.py # Dimensional aggregation DB loading PySpark (Gold)
└── dashboard/
    └── app.py                # Vibrant analytical Streamlit dashboard
```