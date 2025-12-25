# Databricks notebook source
# MAGIC %md
# MAGIC # Synapse Spark Notebook: Load Data to Azure SQL
# MAGIC Migrated from AWS Glue: glue_load_data_to_redshift.py
# MAGIC
# MAGIC This notebook loads processed data to Azure SQL Database:
# MAGIC - Reads processed data from ADLS Gen2
# MAGIC - Adds load_timestamp column
# MAGIC - Writes to Azure SQL Database via JDBC

# COMMAND ----------

from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp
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
    sql_server = getArgument("sql_server")
    sql_database = getArgument("sql_database")
    sql_schema = getArgument("sql_schema")
    sql_table = getArgument("sql_table")
    # Get credentials from Key Vault or pipeline parameters
    sql_username = getArgument("sql_username") if "sql_username" in dir() else None
    sql_password = getArgument("sql_password") if "sql_password" in dir() else None
except:
    # Defaults for local testing
    storage_account_name = "stadataopsdev"
    sql_server = "sql-dataops-dev.database.windows.net"
    sql_database = "dataops"
    sql_schema = "nyc_taxi"
    sql_table = "fhvhv_trips"
    sql_username = "sqladmin"
    sql_password = "YourPassword123!"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Configuration

# COMMAND ----------

processed_container = "processed"
processed_data_path = f"abfss://{processed_container}@{storage_account_name}.dfs.core.windows.net/fhvhv_trips/"

# JDBC URL for Azure SQL Database
jdbc_url = f"jdbc:sqlserver://{sql_server}:1433;database={sql_database};encrypt=true;trustServerCertificate=false;hostNameInCertificate=*.database.windows.net;loginTimeout=30;"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Initialize Spark Session

# COMMAND ----------

spark = SparkSession.builder.getOrCreate()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load Processed Data

# COMMAND ----------
logger.info(f"Reading processed data from: {processed_data_path}")

processed_df = spark.read.option("header", "true").csv(processed_data_path)

# Add a load timestamp
processed_df = processed_df.withColumn("load_timestamp", current_timestamp())

logger.info("Processed data schema before loading to Azure SQL:")
processed_df.printSchema()

# Count records
record_count = processed_df.count()
logger.info(f"Loading {record_count} records to Azure SQL table {sql_schema}.{sql_table}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Write to Azure SQL Database

# COMMAND ----------
logger.info(f"Writing data to Azure SQL table: {sql_schema}.{sql_table}")

try:
    processed_df.write \
        .format("jdbc") \
        .option("url", jdbc_url) \
        .option("dbtable", f"{sql_schema}.{sql_table}") \
        .option("user", sql_username) \
        .option("password", sql_password) \
        .option("driver", "com.microsoft.sqlserver.jdbc.SQLServerDriver") \
        .option("batchsize", 10000) \
        .option("isolationLevel", "READ_UNCOMMITTED") \
        .mode("append") \
        .save()

    logger.info(f"Successfully loaded {record_count} records to Azure SQL table {sql_schema}.{sql_table}")

except Exception as e:
    logger.error(f"Error loading data to Azure SQL: {str(e)}")
    raise e

logger.info("Load data to SQL job completed successfully.")
