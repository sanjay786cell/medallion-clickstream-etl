"""PySpark ETL job that reads a CSV, adds a processing timestamp, and loads the result into BigQuery.

Usage:
    spark-submit process_data.py <PROJECT_ID> <DATASET_ID>
"""

import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from google.cloud import bigquery

def main(project_id: str, dataset_id: str):
    spark = SparkSession.builder.appName("ETLJob").getOrCreate()

    # Resolve the input CSV path (default to data/source.csv)
    data_path = os.getenv("DATA_PATH", "data/source.csv")
    df = spark.read.csv(data_path, header=True, inferSchema=True)

    # Simple transformation: add a processing timestamp column
    df_transformed = df.withColumn("processed_at", F.current_timestamp())

    # Convert to Pandas for BigQuery loading (small datasets are fine for a demo)
    pandas_df = df_transformed.toPandas()

    # Load into BigQuery
    client = bigquery.Client(project=project_id)
    table_id = f"{project_id}.{dataset_id}.etl_table"
    job = client.load_table_from_dataframe(pandas_df, table_id)
    job.result()  # Wait for completion
    print(f"Loaded {pandas_df.shape[0]} rows into {table_id}")

    spark.stop()

if __name__ == "__main__":
    if len(sys.argv) != 3:
        print("Usage: process_data.py <PROJECT_ID> <DATASET_ID>")
        sys.exit(1)
    project_id, dataset_id = sys.argv[1], sys.argv[2]
    main(project_id, dataset_id)
