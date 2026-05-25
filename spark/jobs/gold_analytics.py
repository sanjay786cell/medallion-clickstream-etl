#!/usr/bin/env python3
"""PySpark Gold Analytical Modeling Job

Reads Silver Parquet, computes key business analytical aggregates
(Conversion Funnels, Category Revenues, Session Performance, and Geo Distribution),
and writes the aggregated metrics to the target Data Warehouse (PostgreSQL or BigQuery).
"""

import sys
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from google.cloud import bigquery
from sqlalchemy import create_engine

def get_db_engine():
    """Create a SQLAlchemy engine for PostgreSQL target database."""
    db_user = os.getenv("DB_USER", "postgres")
    db_password = os.getenv("DB_PASSWORD", "postgres")
    db_host = os.getenv("DB_HOST", "localhost")
    db_port = os.getenv("DB_PORT", "5432")
    db_name = os.getenv("DB_NAME", "warehouse")
    
    conn_str = f"postgresql://{db_user}:{db_password}@{db_host}:{db_port}/{db_name}"
    return create_engine(conn_str)

def write_to_warehouse(df_spark, table_name: str, warehouse_type: str, gcp_project: str = None, gcp_dataset: str = None):
    """Writes small Gold aggregates to PostgreSQL or Google BigQuery.
    
    NOTE: Converting Gold tables to Pandas is highly efficient and standard
    because Gold aggregations contain extremely small summarized records 
    (typically dozens to hundreds of rows), avoiding complex and fragile 
    PySpark JDBC driver configurations in local development environments.
    """
    pandas_df = df_spark.toPandas()
    row_count = pandas_df.shape[0]
    
    if warehouse_type.lower() == "bigquery":
        if not gcp_project or not gcp_dataset:
            raise ValueError("BigQuery write selected but GCP Project or Dataset is missing.")
        
        client = bigquery.Client(project=gcp_project)
        full_table_id = f"{gcp_project}.{gcp_dataset}.{table_name}"
        
        # Configure BigQuery write job
        job_config = bigquery.LoadJobConfig(write_disposition="WRITE_TRUNCATE")
        print(f"Loading {row_count} rows into BigQuery table {full_table_id}...")
        job = client.load_table_from_dataframe(pandas_df, full_table_id, job_config=job_config)
        job.result()  # Wait for completion
        print(f"Successfully loaded {table_name} into BigQuery.")
        
    else:
        # Default to PostgreSQL
        print(f"Loading {row_count} rows into PostgreSQL table '{table_name}'...")
        engine = get_db_engine()
        with engine.begin() as conn:
            pandas_df.to_sql(table_name, conn, if_exists="replace", index=False)
        print(f"Successfully loaded '{table_name}' into PostgreSQL.")

def main(input_path: str, warehouse_type: str, gcp_project: str = None, gcp_dataset: str = None):
    spark = SparkSession.builder \
        .appName("OmniStream-GoldAnalytics") \
        .config("spark.sql.session.timeZone", "UTC") \
        .getOrCreate()
        
    print(f"Starting Gold Analytical Modeling. Input: {input_path}, Destination: {warehouse_type}")

    # Read Silver data
    if not os.path.exists(input_path):
        print(f"Silver path {input_path} does not exist. Skipping.")
        spark.stop()
        return

    df_silver = spark.read.parquet(input_path)
    
    # Extract event_date from path if missing (Spark partition pruning behavior)
    if "event_date" not in df_silver.columns:
        import re
        match = re.search(r"event_date=(\d{4}-\d{2}-\d{2})", input_path)
        if match:
            date_str = match.group(1)
            df_silver = df_silver.withColumn("event_date", F.to_date(F.lit(date_str)))
            print(f"Extracted missing partition event_date '{date_str}' from path.")
        else:
            df_silver = df_silver.withColumn("event_date", F.current_date())
    if df_silver.count() == 0:
        print("No records found in Silver. Exiting.")
        spark.stop()
        return

    # --- 1. Gold Metric: Revenue & Sales by Category ---
    print("Computing Category Revenue aggregates...")
    df_revenue = df_silver.filter(F.col("event_type") == "purchase") \
        .groupBy("event_date", "category") \
        .agg(
            F.round(F.sum("price"), 2).alias("total_revenue"),
            F.count("event_id").alias("sales_count"),
            F.countDistinct("user_id").alias("unique_purchasers")
        ) \
        .orderBy("event_date", F.desc("total_revenue"))

    # --- 2. Gold Metric: Conversion Funnel by Device ---
    print("Computing Conversion Funnel aggregates...")
    df_funnel = df_silver.groupBy("event_date", "device") \
        .agg(
            F.countDistinct(F.when(F.col("event_type") == "page_view", F.col("session_id"))).alias("sessions_page_view"),
            F.countDistinct(F.when(F.col("event_type") == "product_view", F.col("session_id"))).alias("sessions_product_view"),
            F.countDistinct(F.when(F.col("event_type") == "add_to_cart", F.col("session_id"))).alias("sessions_add_to_cart"),
            F.countDistinct(F.when(F.col("event_type") == "purchase", F.col("session_id"))).alias("sessions_purchase")
        ) \
        .orderBy("event_date", "device")

    # --- 3. Gold Metric: Session Performance (Duration & Bounces) ---
    print("Computing Session Performance metrics...")
    # Calculate session-level duration and event count
    session_window = df_silver.groupBy("event_date", "session_id") \
        .agg(
            F.count("event_id").alias("events_per_session"),
            ((F.max(F.col("event_timestamp")).cast("long") - F.min(F.col("event_timestamp")).cast("long"))).alias("duration_seconds")
        )
    
    # Aggregate to daily session performance
    df_sessions = session_window.groupBy("event_date") \
        .agg(
            F.count("session_id").alias("total_sessions"),
            F.round(F.avg("duration_seconds"), 1).alias("avg_session_duration_sec"),
            F.round(F.avg("events_per_session"), 1).alias("avg_actions_per_session"),
            # A bounce is a session with only 1 event
            F.round(
                F.sum(F.when(F.col("events_per_session") == 1, 1).otherwise(0)) / F.count("session_id") * 100, 2
            ).alias("bounce_rate_pct")
        ) \
        .orderBy("event_date")

    # --- 4. Gold Metric: Geographic Analytics ---
    print("Computing Geographic Revenue aggregates...")
    df_geo = df_silver.groupBy("event_date", "country", "region") \
        .agg(
            F.round(F.sum(F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(0)), 2).alias("total_revenue"),
            F.count(F.when(F.col("event_type") == "purchase", F.col("event_id"))).alias("sales_count"),
            F.countDistinct("user_id").alias("unique_users")
        ) \
        .orderBy("event_date", F.desc("total_revenue"))

    # --- Write Gold tables to Warehouse ---
    write_to_warehouse(df_revenue, "gold_revenue_by_category", warehouse_type, gcp_project, gcp_dataset)
    write_to_warehouse(df_funnel, "gold_conversion_funnel", warehouse_type, gcp_project, gcp_dataset)
    write_to_warehouse(df_sessions, "gold_session_metrics", warehouse_type, gcp_project, gcp_dataset)
    write_to_warehouse(df_geo, "gold_geo_analytics", warehouse_type, gcp_project, gcp_dataset)

    print("Gold Analytical Modeling jobs completed successfully!")
    spark.stop()

if __name__ == "__main__":
    if len(sys.argv) < 3:
        print("Usage: gold_analytics.py <input_path> <warehouse_type> [<gcp_project> <gcp_dataset>]")
        sys.exit(1)
        
    in_path = sys.argv[1]
    wh_type = sys.argv[2]
    
    gcp_proj = sys.argv[3] if len(sys.argv) > 3 else None
    gcp_data = sys.argv[4] if len(sys.argv) > 4 else None
    
    main(in_path, wh_type, gcp_proj, gcp_data)
