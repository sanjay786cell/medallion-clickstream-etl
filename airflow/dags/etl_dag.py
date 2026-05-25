"""Airflow DAG that runs the PySpark ETL job.

The DAG demonstrates a simple extract‑transform‑load workflow:
- **Extract/Transform** is performed by ``spark/jobs/process_data.py``.
- The job receives the GCP project ID and dataset name as arguments.
- Airflow variables ``gcp_project_id`` and ``gcp_dataset`` should be set via the UI or a ``.env`` file.
"""

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.utils.dates import days_ago

default_args = {
    "owner": "data_engineer",
    "retries": 1,
    "retry_delay": "5m",
}

with DAG(
    dag_id="etl_pipeline",
    default_args=default_args,
    description="ETL pipeline using PySpark and BigQuery",
    schedule_interval="@daily",
    start_date=days_ago(1),
    catchup=False,
) as dag:
    run_spark = BashOperator(
        task_id="run_spark_job",
        bash_command=(
            "spark-submit "
            "--master local[*] "
            "/app/spark/jobs/process_data.py "
            "{{ var.value.gcp_project_id }} "
            "{{ var.value.gcp_dataset }}"
        ),
        env={
            "GOOGLE_APPLICATION_CREDENTIALS": "/app/service_account.json",
        },
    )

    run_spark
