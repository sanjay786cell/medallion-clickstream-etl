from datetime import datetime, timedelta
import os
import sys
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.models import Variable
from sqlalchemy import create_engine

# Default task arguments showing professional operational configurations
default_args = {
    "owner": "data_engineering_team",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

def generate_mock_clickstream(ds, **kwargs):
    """Executes the Python generator to create daily clickstream data.
    By using the ds (execution date) parameter, we support clean historical backfills!
    """
    # Import and run generator logically or run via python command
    script_path = "/app/spark/jobs/generator.py"
    output_dir = "/app/data/raw"
    
    # We execute it to generate exactly 1 day of data for the 'ds' date
    # To do this cleanly, we call the script using python command-line execution
    os.system(f"python3 {script_path} --date {ds} --sessions 150 --output-dir {output_dir}")
    print(f"Mock clickstream generated for date: {ds}")

def verify_raw_data_exists(ds, **kwargs):
    """Data Quality Sensor: Verifies that the expected raw clickstream file is present."""
    expected_file = f"/app/data/raw/clickstream_{ds}.json"
    if not os.path.exists(expected_file):
        raise FileNotFoundError(f"Raw data file not found: {expected_file}. Halting pipeline.")
    print(f"Verified raw data file exists: {expected_file}")

def run_data_warehouse_validation(ds, **kwargs):
    """Data Quality Check: Queries the Postgres OLAP Warehouse to verify the Gold aggregates.
    Ensures that data was successfully loaded and is non-empty for the execution date.
    """
    db_user = os.getenv("DB_USER", "postgres")
    db_password = os.getenv("DB_PASSWORD", "postgres")
    db_host = os.getenv("DB_HOST", "postgres")  # Inside docker compose network, host is 'postgres'
    db_port = os.getenv("DB_PORT", "5432")
    db_name = os.getenv("DB_NAME", "warehouse")
    
    conn_str = f"postgresql://{db_user}:{db_password}@{db_host}:{db_port}/{db_name}"
    engine = create_engine(conn_str)
    
    print(f"Running Data Quality Validation for date: {ds}...")
    
    # Check category revenues
    with engine.connect() as conn:
        # 1. Count check
        res = conn.execute(f"SELECT COUNT(*) FROM gold_revenue_by_category WHERE event_date = '{ds}'")
        row_count = res.scalar()
        print(f"Validated gold_revenue_by_category: Found {row_count} records for {ds}.")
        
        # 2. Revenue sign check (Data Quality Rule: Revenue must be positive)
        res_rev = conn.execute(f"SELECT SUM(total_revenue) FROM gold_revenue_by_category WHERE event_date = '{ds}'")
        sum_revenue = res_rev.scalar()
        print(f"Total Revenue in Gold for {ds}: ${sum_revenue or 0:.2f}")
        
        if row_count == 0:
            raise ValueError(f"Data Quality Gate Failed: Zero rows found in Gold table for date {ds}!")
            
        if sum_revenue is not None and sum_revenue < 0:
            raise ValueError(f"Data Quality Gate Failed: Negative total revenue (${sum_revenue:.2f}) detected in Gold tables!")

    print("Post-load Database Integrity and Data Quality validations PASSED successfully!")


with DAG(
    dag_id="omnistream_medallion_pipeline",
    default_args=default_args,
    description="End-to-End E-Commerce Medallion Clickstream Pipeline (Bronze -> Silver -> Gold)",
    schedule_interval="@daily",
    start_date=datetime(2026, 5, 20),  # Set to a recent date for historical backfill demo!
    catchup=True,                       # Allow backfills to demonstrate scheduling power!
    max_active_runs=1,
) as dag:

    # 1. Data Generation Stage
    generate_data = PythonOperator(
        task_id="generate_clickstream_events",
        python_callable=generate_mock_clickstream,
    )

    # 2. Raw Data Ingestion Gate
    check_raw_data = PythonOperator(
        task_id="check_raw_data_sensor",
        python_callable=verify_raw_data_exists,
    )

    # 3. Bronze Ingestion Layer (PySpark)
    # Reads raw JSON, appends ingestion metadata, and writes to Bronze Parquet partitioned by date
    bronze_ingestion = BashOperator(
        task_id="spark_bronze_ingestion",
        bash_command=(
            "spark-submit "
            "--master local[*] "
            "/app/spark/jobs/bronze_ingest.py "
            "/app/data/raw/clickstream_{{ ds }}.json "
            "/app/data/lake/bronze"
        ),
    )

    # 4. Silver Cleansing & Enrichment Layer (PySpark)
    # Reads Bronze Parquet, cleans data, geocodes IPs, parses User-Agents, and performs DQ checks
    silver_cleansing = BashOperator(
        task_id="spark_silver_cleansing",
        bash_command=(
            "spark-submit "
            "--master local[*] "
            "/app/spark/jobs/silver_clean.py "
            "/app/data/lake/bronze/event_date={{ ds }} "
            "/app/data/lake/silver "
            "/app/data/lake/silver_audit"
        ),
    )

    # 5. Gold Analytical Aggregations & DB Load Layer (PySpark)
    # Computes business models (funnels, sessions, geo) and loads them to Postgres / BigQuery
    # Reads the WAREHOUSE_TYPE env variable (defaults to postgres)
    default_wh = os.environ.get('WAREHOUSE_TYPE', 'postgres')
    gold_analytics = BashOperator(
        task_id="spark_gold_modeling_and_load",
        bash_command=(
            "spark-submit "
            "--master local[*] "
            "/app/spark/jobs/gold_analytics.py "
            "/app/data/lake/silver/event_date={{ ds }} "
            f"{{{{ var.value.get('warehouse_type', '{default_wh}') }}}} "
            "{{ var.value.get('gcp_project_id', '') }} "
            "{{ var.value.get('gcp_dataset', '') }}"
        ),
    )

    # 6. Post-load Data Warehouse Validation
    validate_warehouse = PythonOperator(
        task_id="validate_warehouse_loads",
        python_callable=run_data_warehouse_validation,
    )

    # Define operational dependencies
    generate_data >> check_raw_data >> bronze_ingestion >> silver_cleansing >> gold_analytics >> validate_warehouse
