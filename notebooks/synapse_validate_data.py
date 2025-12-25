# Databricks notebook source
# MAGIC %md
# MAGIC # Synapse Spark Notebook: Validate Data
# MAGIC Migrated from AWS Glue: glue_validate_data.py
# MAGIC
# MAGIC This notebook validates processed data before loading to Azure SQL:
# MAGIC - Reads processed trip data from ADLS Gen2
# MAGIC - Validates PULocationID and DOLocationID against master lookup
# MAGIC - Writes failed records to validation failures container
# MAGIC - Raises exception if validation fails

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit
import logging

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Notebook Parameters

# COMMAND ----------
try:
    storage_account_name = getArgument("storage_account_name")
except:
    storage_account_name = "stadataopsdev"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

raw_container = "raw"
processed_container = "processed"
validation_container = "validation-failures"

# ADLS Gen2 paths
processed_data_path = f"abfss://{processed_container}@{storage_account_name}.dfs.core.windows.net/fhvhv_trips/"
taxi_zones_path = f"abfss://{raw_container}@{storage_account_name}.dfs.core.windows.net/taxi_zone_lookup.csv"
failure_output_path = f"abfss://{validation_container}@{storage_account_name}.dfs.core.windows.net/fhvhv_trips/"

logger.info(f"Starting data validation for data in: {processed_data_path}")
logger.info(f"Master taxi zone data location: {taxi_zones_path}")
logger.info(f"Validation failure output path: {failure_output_path}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Initialize Spark Session

# COMMAND ----------

spark = SparkSession.builder.getOrCreate()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Data Loading
# MAGIC Load the processed trip data and taxi zone lookup table

# COMMAND ----------

# Load the processed trip data from ADLS Gen2
try:
    logger.info("Loading processed FHVHV trip data...")
    processed_trip_df = spark.read.option("header", "true").csv(processed_data_path)
    # Ensure location IDs are treated as the correct type for joining
    processed_trip_df = processed_trip_df.withColumn("PULocationID", col("PULocationID").cast("integer")) \
                                         .withColumn("DOLocationID", col("DOLocationID").cast("integer"))
except Exception as e:
    logger.error(f"Error loading processed data from {processed_data_path}. Please ensure the path is correct and data exists.")
    raise e

# Load the taxi zone lookup table (master data)
try:
    logger.info("Loading taxi zone lookup data...")
    zones_df = spark.read.option("header", "true").csv(taxi_zones_path)
    # Select and cast the LocationID for accurate joining
    zone_ids_df = zones_df.select(col("LocationID").cast("integer")).distinct()
except Exception as e:
    logger.error(f"Error loading taxi zone lookup data from {taxi_zones_path}.")
    raise e

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validation Logic
# MAGIC Check if PULocationID and DOLocationID exist in master zone lookup

# COMMAND ----------

logger.info("Performing validation checks...")

# Rule 1: PULocationID must exist in the master zone lookup table
# Use a left anti join to find trips where PULocationID is not in the zone lookup
invalid_pickup_locations_df = processed_trip_df.join(
    zone_ids_df,
    processed_trip_df["PULocationID"] == zone_ids_df["LocationID"],
    "left_anti"
).withColumn("validation_error", lit("Invalid PULocationID"))

# Rule 2: DOLocationID must exist in the master zone lookup table
# Use a left anti join to find trips where DOLocationID is not in the zone lookup
invalid_dropoff_locations_df = processed_trip_df.join(
    zone_ids_df,
    processed_trip_df["DOLocationID"] == zone_ids_df["LocationID"],
    "left_anti"
).withColumn("validation_error", lit("Invalid DOLocationID"))

# Combine all invalid records into a single DataFrame
invalid_records_df = invalid_pickup_locations_df.unionByName(invalid_dropoff_locations_df).distinct()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validation Outcome
# MAGIC Determine if validation passed or failed and handle results

# COMMAND ----------
invalid_count = invalid_records_df.count()

if invalid_count > 0:
    logger.error(f"VALIDATION FAILED: Found {invalid_count} records with invalid LocationIDs.")

    # Show a sample of invalid records in the logs
    logger.info("Sample of invalid records:")
    invalid_records_df.show(20, truncate=False)

    # Write the failed records to ADLS Gen2 for analysis
    logger.info(f"Writing {invalid_count} invalid records to: {failure_output_path}")
    invalid_records_df.write \
        .mode("overwrite") \
        .option("header", "true") \
        .csv(failure_output_path)

    # Raise an exception to mark the job as 'Failed'
    raise Exception(f"{invalid_count} records failed validation. See logs and output at {failure_output_path} for details.")
else:
    logger.info("VALIDATION SUCCESSFUL: All PULocationID and DOLocationID values are valid.")

logger.info("Validation job completed.")
