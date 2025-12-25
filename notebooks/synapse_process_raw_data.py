# Databricks notebook source
# MAGIC %md
# MAGIC # Synapse Spark Notebook: Process Raw Data
# MAGIC Migrated from AWS Glue: glue_process_raw_data.py
# MAGIC
# MAGIC This notebook processes raw NYC FHV (For-Hire Vehicle) trip data:
# MAGIC - Reads raw Parquet files from ADLS Gen2
# MAGIC - Joins with taxi zone lookup CSV for geographic enrichment
# MAGIC - Adds temporal dimensions (pickup_year, pickup_month)
# MAGIC - Filters invalid records and sanitizes partition columns
# MAGIC - Writes processed data to ADLS Gen2 in partitioned CSV format

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date, year, month, lit, regexp_replace
import logging

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Notebook Parameters
# MAGIC These parameters are passed from Synapse Pipeline
# MAGIC In Synapse notebooks, use: storage_account_name = getArgument("storage_account_name")
# MAGIC For local testing, set default values

# COMMAND ----------

# Get parameters from pipeline (Synapse-specific)
try:
    storage_account_name = getArgument("storage_account_name")
except:
    # Default for local testing
    storage_account_name = "stadataopsdev"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration
# MAGIC ADLS Gen2 paths (Azure equivalent of S3)

# COMMAND ----------
raw_container = "raw"
processed_container = "processed"

base_path = f"abfss://{raw_container}@{storage_account_name}.dfs.core.windows.net"
taxi_zones_path = f"{base_path}/taxi_zone_lookup.csv"
raw_trips_path = f"{base_path}/fhvhv_trips/"
output_path = f"abfss://{processed_container}@{storage_account_name}.dfs.core.windows.net/fhvhv_trips/"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Initialize Spark Session
# MAGIC In Synapse notebooks, spark session is already available

# COMMAND ----------

spark = SparkSession.builder.getOrCreate()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Loading

# COMMAND ----------
logger.info(f"Loading raw trip data from: {raw_trips_path}")
raw_trip_df = spark.read.parquet(raw_trips_path)

logger.info(f"Loading taxi zone lookup data from: {taxi_zones_path}")
zones_df = spark.read.option("header", "true").csv(taxi_zones_path)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Transformation
# MAGIC Create pickup and dropoff zone DataFrames and join with trip data

# COMMAND ----------

# Create pickup zone DataFrame with renamed columns
pu_zones_df = zones_df.withColumnRenamed("LocationID", "PULocationID") \
                      .withColumnRenamed("Borough", "PU_Borough") \
                      .withColumnRenamed("Zone", "PU_Zone") \
                      .withColumnRenamed("service_zone", "PU_service_zone")

# Create dropoff zone DataFrame with renamed columns
do_zones_df = zones_df.withColumnRenamed("LocationID", "DOLocationID") \
                      .withColumnRenamed("Borough", "DO_Borough") \
                      .withColumnRenamed("Zone", "DO_Zone") \
                      .withColumnRenamed("service_zone", "DO_service_zone")

# Join trip data with pickup zones
enriched_df = raw_trip_df.join(
    pu_zones_df,
    raw_trip_df["PULocationID"] == pu_zones_df["PULocationID"],
    "left"
).drop(pu_zones_df["PULocationID"])

# Join with dropoff zones
enriched_df = enriched_df.join(
    do_zones_df,
    enriched_df["DOLocationID"] == do_zones_df["DOLocationID"],
    "left"
).drop(do_zones_df["DOLocationID"])

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Validation and Filtering
# MAGIC Filter out records with null borough values

# COMMAND ----------
pre_filter_count = enriched_df.count()
logger.info(f"Total records after joins: {pre_filter_count}")

# Filter out records with null borough values
enriched_df = enriched_df.filter(
    col("PU_Borough").isNotNull() & col("DO_Borough").isNotNull()
)

post_filter_count = enriched_df.count()
logger.info(f"Records dropped due to invalid LocationID: {pre_filter_count - post_filter_count}")
logger.info(f"Total valid records to be stored: {post_filter_count}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Cleaning and Partitioning
# MAGIC Add date/temporal columns and sanitize partition columns

# COMMAND ----------

# Add date and temporal columns
df_with_partitions = enriched_df.withColumn("pickup_date", to_date(col("pickup_datetime")))
df_with_partitions = df_with_partitions.withColumn("pickup_year", year(col("pickup_date"))) \
                                       .withColumn("pickup_month", month(col("pickup_date")))

# Filter out records where partition key values are null or empty
final_df = df_with_partitions.filter(
    col("pickup_year").isNotNull() &
    col("pickup_month").isNotNull() &
    col("PU_Borough").isNotNull() & (col("PU_Borough") != "") &
    col("PU_Zone").isNotNull() & (col("PU_Zone") != "")
)

# Sanitize string-based partition columns to remove special characters
final_df = final_df.withColumn("PU_Borough_sanitized", regexp_replace(col("PU_Borough"), r"[^a-zA-Z0-9 ]", "_")) \
                   .withColumn("PU_Zone_sanitized", regexp_replace(col("PU_Zone"), r"[^a-zA-Z0-9 ]", "_"))

logger.info(f"Final record count after all cleaning: {final_df.count()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Storage
# MAGIC Write the processed and validated data to ADLS Gen2

# COMMAND ----------
logger.info(f"Writing processed data to: {output_path}")
final_df.write \
    .mode("overwrite") \
    .partitionBy("pickup_year", "pickup_month", "PU_Borough_sanitized", "PU_Zone_sanitized") \
    .csv(output_path, header=True)

logger.info("Process raw data job completed successfully.")
