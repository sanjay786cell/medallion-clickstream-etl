#!/usr/bin/env python3
"""PySpark Bronze Ingestion Job

Reads raw clickstream JSON events, enriches them with ingestion metadata,
and writes them to Bronze Parquet storage.
"""

import sys
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

def main(input_path: str, output_path: str):
    # Initialize Spark Session
    spark = SparkSession.builder \
        .appName("OmniStream-BronzeIngest") \
        .config("spark.sql.session.timeZone", "UTC") \
        .getOrCreate()
        
    print(f"Starting Bronze Ingestion. Input: {input_path}, Output: {output_path}")

    # Explicit schema definition for raw clickstream events
    schema = StructType([
        StructField("event_id", StringType(), True),
        StructField("user_id", StringType(), True),
        StructField("session_id", StringType(), True),
        StructField("event_type", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("category", StringType(), True),
        StructField("price", DoubleType(), True),
        StructField("timestamp", StringType(), True),  # Read as string, parse to timestamp later
        StructField("ip_address", StringType(), True),
        StructField("user_agent", StringType(), True),
        StructField("device", StringType(), True)
    ])

    # Read raw JSON data
    print("Reading raw JSON files...")
    df_raw = spark.read.schema(schema).json(input_path)

    # 1. Add Ingestion Metadata columns
    # _ingested_at: Timestamp when this Spark job processed the record
    # _source_file: Name of the raw file containing the record (great for auditing!)
    df_bronze = df_raw \
        .withColumn("_ingested_at", F.current_timestamp()) \
        .withColumn("_source_file", F.input_file_name())

    # 2. Add an event_date partition column derived from the timestamp
    # We first parse the string timestamp to a TimestampType, then extract the date
    df_bronze_partitioned = df_bronze \
        .withColumn("parsed_timestamp", F.to_timestamp(df_bronze["timestamp"])) \
        .withColumn("event_date", F.coalesce(
            F.to_date(F.to_timestamp(df_bronze["timestamp"])),
            F.current_date()  # Fallback to current date if missing/unparseable
        )) \
        .drop("parsed_timestamp")

    print("Writing to Bronze Lakehouse partitioned by event_date...")
    # Write to Bronze Parquet storage, appending new runs
    df_bronze_partitioned.write \
        .mode("append") \
        .partitionBy("event_date") \
        .parquet(output_path)

    # Count rows processed
    row_count = df_bronze_partitioned.count()
    print(f"Bronze ingestion completed successfully. Processed {row_count} rows.")
    
    spark.stop()

if __name__ == "__main__":
    if len(sys.argv) < 3:
        print("Usage: bronze_ingest.py <input_path> <output_path>")
        sys.exit(1)
        
    in_path = sys.argv[1]
    out_path = sys.argv[2]
    main(in_path, out_path)
