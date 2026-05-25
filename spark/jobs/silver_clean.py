#!/usr/bin/env python3
"""PySpark Silver Cleansing & Enrichment Job

Reads Bronze Parquet, performs deduplication, cleans anomalies,
enriches IP addresses and User-Agents, conducts Data Quality checks,
and writes to Silver Parquet while saving a quality audit report.
"""

import sys
import os
import json
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructType, StructField

def get_ip_geocoding_df(spark):
    """Creates a mapping DataFrame for IP-to-Country/Region geocoding."""
    # List of generated IP prefixes from the generator
    data = [
        ("192.168.1.", "Local Network", "Private"),
        ("54.240.161.", "United States", "Virginia"),
        ("46.51.192.", "Ireland", "Leinster"),
        ("52.95.120.", "Germany", "Hesse"),
        ("175.41.29.", "Japan", "Tokyo"),
        ("150.101.0.", "Australia", "New South Wales"),
        ("200.221.2.", "Brazil", "Sao Paulo"),
        ("103.86.176.", "India", "Maharashtra"),
        ("196.25.255.", "South Africa", "Gauteng"),
        ("24.48.0.", "Canada", "Quebec")
    ]
    schema = StructType([
        StructField("ip_prefix", StringType(), False),
        StructField("country", StringType(), False),
        StructField("region", StringType(), False)
    ])
    return spark.createDataFrame(data, schema)

def main(input_path: str, output_path: str, audit_path: str):
    spark = SparkSession.builder \
        .appName("OmniStream-SilverClean") \
        .config("spark.sql.session.timeZone", "UTC") \
        .getOrCreate()
        
    print(f"Starting Silver Process. Input: {input_path}, Output: {output_path}")

    # Read Bronze data
    if not os.path.exists(input_path):
        print(f"Bronze path {input_path} does not exist. Skipping.")
        spark.stop()
        return

    df_bronze = spark.read.parquet(input_path)
    
    # Extract event_date from path if missing (Spark partition pruning behavior)
    if "event_date" not in df_bronze.columns:
        import re
        match = re.search(r"event_date=(\d{4}-\d{2}-\d{2})", input_path)
        if match:
            date_str = match.group(1)
            df_bronze = df_bronze.withColumn("event_date", F.to_date(F.lit(date_str)))
            print(f"Extracted missing partition event_date '{date_str}' from path.")
        else:
            df_bronze = df_bronze.withColumn("event_date", F.current_date())
    total_bronze_count = df_bronze.count()
    print(f"Total Bronze records to process: {total_bronze_count}")

    if total_bronze_count == 0:
        print("No records found in Bronze. Exiting.")
        spark.stop()
        return

    # --- 1. Deduplication ---
    # Deduplicate based on event_id and timestamp, keeping the first occurrence
    df_dedup = df_bronze.dropDuplicates(["event_id", "timestamp"])
    dedup_count = df_dedup.count()
    duplicate_rows = total_bronze_count - dedup_count
    print(f"Deduplicated: Removed {duplicate_rows} duplicate rows.")

    # --- 2. Data Cleansing & Validation ---
    # Filter rows with null key columns
    df_clean_keys = df_dedup.filter(
        F.col("event_id").isNotNull() &
        F.col("user_id").isNotNull() &
        F.col("session_id").isNotNull() &
        F.col("event_type").isNotNull()
    )

    # Filter out price anomalies (e.g. negative prices)
    # If price is null (like in page_view), that's fine, but if it exists, it must be >= 0
    df_cleansed = df_clean_keys.filter(
        (F.col("price").isNull()) | (F.col("price") >= 0)
    )

    clean_count = df_cleansed.count()
    corrupt_rows = dedup_count - clean_count
    print(f"Cleansed: Filtered out {corrupt_rows} invalid/corrupt rows.")

    # --- 3. Data Enrichment ---
    # Parse event_timestamp properly
    df_enriched = df_cleansed.withColumn(
        "event_timestamp", F.to_timestamp(F.col("timestamp"))
    )

    # User Agent Parsing using PySpark regex
    # Browser extraction
    df_enriched = df_enriched.withColumn(
        "browser",
        F.when(F.col("user_agent").like("%Firefox%"), "Firefox")
        .when(F.col("user_agent").like("%Chrome%"), "Chrome")
        .when(F.col("user_agent").like("%Safari%"), "Safari")
        .otherwise("Other")
    )
    
    # OS extraction
    df_enriched = df_enriched.withColumn(
        "operating_system",
        F.when(F.col("user_agent").like("%Windows%"), "Windows")
        .when(F.col("user_agent").like("%Macintosh%") | F.col("user_agent").like("%Mac OS X%"), "macOS")
        .when(F.col("user_agent").like("%iPhone%") | F.col("user_agent").like("%iPad%"), "iOS")
        .when(F.col("user_agent").like("%Android%"), "Android")
        .when(F.col("user_agent").like("%Linux%"), "Linux")
        .otherwise("Other")
    )

    # IP Geocoding lookup
    # We extract the prefix of the IP (first three octets + dot) to perform a join
    # E.g. 54.240.161.42 -> 54.240.161.
    df_enriched = df_enriched.withColumn(
        "ip_prefix",
        F.regexp_extract(F.col("ip_address"), r"^(\d{1,3}\.\d{1,3}\.\d{1,3}\.)", 1)
    )

    geo_lookup_df = get_ip_geocoding_df(spark)
    
    # Left join with geocoding lookup and fill missing values with "Unknown"
    df_final = df_enriched.join(geo_lookup_df, "ip_prefix", "left") \
        .withColumn("country", F.coalesce(F.col("country"), F.lit("Unknown"))) \
        .withColumn("region", F.coalesce(F.col("region"), F.lit("Unknown"))) \
        .drop("ip_prefix")

    # --- 4. Data Quality Audit Framework ---
    # Quality metrics
    dq_failure_rate = (corrupt_rows + duplicate_rows) / total_bronze_count if total_bronze_count > 0 else 0
    dq_status = "PASSED"
    
    # SLA / DQ Check: Fail the pipeline if more than 15% of records are bad/duplicates
    DQ_THRESHOLD = 0.15
    if dq_failure_rate > DQ_THRESHOLD:
        dq_status = "FAILED"
        print(f"[ERROR] Data Quality Gate Failed! Bad records rate: {dq_failure_rate:.2%}, Threshold: {DQ_THRESHOLD:.2%}")
        
    audit_report = {
        "job_name": "OmniStream-SilverClean",
        "timestamp": datetime.utcnow().isoformat(),
        "input_records": total_bronze_count,
        "duplicate_records_removed": duplicate_rows,
        "corrupt_records_removed": corrupt_rows,
        "clean_records_output": clean_count,
        "failure_rate": dq_failure_rate,
        "dq_threshold": DQ_THRESHOLD,
        "status": dq_status
    }

    # Save DQ audit report
    os.makedirs(audit_path, exist_ok=True)
    audit_file = os.path.join(audit_path, f"audit_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}.json")
    with open(audit_file, "w") as f:
        json.dump(audit_report, f, indent=4)
        
    print(f"Saved Data Quality Audit Report to: {audit_file}")
    
    if dq_status == "FAILED":
        raise ValueError(f"Pipeline stopped. Data Quality validation failed with {dq_failure_rate:.2%} issues.")

    # --- 5. Write to Silver Lakehouse ---
    print("Writing enriched & clean data to Silver Lakehouse...")
    df_final.write \
        .mode("overwrite") \
        .partitionBy("event_date") \
        .parquet(output_path)

    print(f"Silver cleaning completed successfully. Output {clean_count} records.")
    spark.stop()

if __name__ == "__main__":
    if len(sys.argv) < 4:
        print("Usage: silver_clean.py <input_path> <output_path> <audit_path>")
        sys.exit(1)
        
    in_path = sys.argv[1]
    out_path = sys.argv[2]
    aud_path = sys.argv[3]
    main(in_path, out_path, aud_path)
