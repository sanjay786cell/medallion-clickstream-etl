# Data Engineering Project Showcase

## Overview
A sample data engineering pipeline demonstrating core skills:
- **Python** for orchestration and helper scripts
- **PySpark** for distributed data processing
- **Apache Airflow** for workflow orchestration
- **Google BigQuery** as a cloud data warehouse
- **ETL** (Extract‑Transform‑Load) end‑to‑end workflow

The project is intentionally lightweight but fully functional. It can be cloned, containerized, and run locally or in a GCP environment.

## Architecture
```
Extract (CSV) → PySpark job (transform) → BigQuery (load)
        ^                                  |
        |---------------- Airflow DAG -----|
```

- **Airflow** schedules the pipeline and triggers the PySpark job.
- **PySpark** reads a CSV (or any source), performs a simple transformation, and writes the result to a BigQuery table.
- **BigQuery** stores the processed data for downstream analytics.

## Project Structure
```
DE_proj/
├── README.md               # This file
├── .gitignore              # Git ignore rules
├── requirements.txt         # Python dependencies
├── Dockerfile              # Container for Airflow + Spark
├── Makefile                # Convenience commands
├── .env.example            # Example environment variables
├── config/
│   └── gcp_config.py       # Helper to load GCP credentials
├── airflow/
│   └── dags/
│       └── etl_dag.py     # Airflow DAG definition
└── spark/
    └── jobs/
        └── process_data.py # PySpark ETL job
```

## Prerequisites
- Python 3.9+ (recommended Python 3.10)
- Docker (optional, for containerized run)
- A Google Cloud project with a service‑account key that has `bigquery.tables.create` and `bigquery.jobs.create` permissions.
- Basic familiarity with Airflow CLI commands.

## Setup (local, non‑Docker)
```bash
# Create a virtual environment
python -m venv .venv
source .venv/bin/activate

# Install Python dependencies
pip install -r requirements.txt

# Copy example env and edit it
cp .env.example .env
# Edit .env with your GCP credentials, project ID, dataset, etc.

# Initialize Airflow metadata DB and create an admin user
make init-airflow

# Start Airflow webserver and scheduler (in separate terminals or background)
make run-airflow
```

Visit `http://localhost:8080` and trigger the **etl_pipeline** DAG.

## Run the PySpark job directly (for testing)
```bash
make run-spark
```

The job reads `data/source.csv` (or any CSV placed there) and loads the result into the BigQuery table `<GCP_PROJECT_ID>.<GCP_DATASET>.etl_table`.

## Containerized execution (Docker)
```bash
# Build the Docker image
docker build -t deproj:latest .

# Run the container (Airflow runs in standalone mode)
docker run -p 8080:8080 \
    -v "$PWD/.env:/app/.env" \
    deproj:latest
```

## Next steps
- Extend the PySpark job with more complex transformations.
- Add downstream analytics (e.g., dbt models) that consume the BigQuery table.
- Hook up source data from GCS or Pub/Sub for a streaming variant.

---
*This project skeleton is designed to be a showcase repository for data‑engineering roles. Feel free to expand it with real data sources, additional DAGs, tests, and CI/CD pipelines.*