# Databricks notebook source
# MAGIC %md
# MAGIC # Synapse Spark Notebook: Manage SQL Schema
# MAGIC Migrated from AWS Glue: glue_manage_redshift_schema.py
# MAGIC
# MAGIC This notebook creates Azure SQL Database schema and tables:
# MAGIC - Reads processed data schema from ADLS Gen2
# MAGIC - Converts Spark types to T-SQL types
# MAGIC - Creates schema and table in Azure SQL Database
# MAGIC - Uses pyodbc for direct SQL connection

# COMMAND ----------

from pyspark.sql import SparkSession
import pyodbc
import logging

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Type Mapping: Spark to Azure SQL (T-SQL)

# COMMAND ----------
TYPE_MAPPING = {
    'string': 'NVARCHAR(256)',
    'long': 'BIGINT',
    'int': 'INT',
    'integer': 'INT',
    'double': 'FLOAT',
    'float': 'REAL',
    'boolean': 'BIT',
    'binary': 'VARBINARY(MAX)',
    'timestamp': 'DATETIME2',
    'date': 'DATE',
    'array': 'NVARCHAR(MAX)',      # Arrays stored as JSON strings
    'map': 'NVARCHAR(MAX)',        # Maps stored as JSON strings
    'struct': 'NVARCHAR(MAX)',     # Structs stored as JSON strings
    'decimal': 'DECIMAL(18,2)'
}

# COMMAND ----------

# MAGIC %md
# MAGIC ## Helper Functions

# COMMAND ----------

def get_sql_type(spark_type):
    """Convert Spark type to Azure SQL type"""
    base_type = str(spark_type).lower()
    # Handle parameterized types like decimal(10,2)
    if '(' in base_type:
        base_type = base_type.split('(')[0]
    return TYPE_MAPPING.get(base_type, 'NVARCHAR(256)')

def create_table_ddl(schema_name, table_name, spark_schema):
    """Generate Azure SQL CREATE TABLE DDL"""
    column_definitions = []

    for field in spark_schema.fields:
        col_name = field.name.lower()
        col_type = get_sql_type(field.dataType)
        column_definitions.append(f"    [{col_name}] {col_type}")

    # Add load_timestamp column
    column_definitions.append("    [load_timestamp] DATETIME2")

    columns_sql = ',\n'.join(column_definitions)

    # Create the DDL statement
    ddl = f"""
IF NOT EXISTS (SELECT * FROM sys.tables t
               JOIN sys.schemas s ON t.schema_id = s.schema_id
               WHERE s.name = '{schema_name}' AND t.name = '{table_name}')
BEGIN
    CREATE TABLE [{schema_name}].[{table_name}] (
{columns_sql}
    )
END
"""
    return ddl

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

# COMMAND ----------

# MAGIC %md
# MAGIC ## Initialize Spark Session

# COMMAND ----------

spark = SparkSession.builder.getOrCreate()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Main Execution
# MAGIC 1. Get schema from processed data
# MAGIC 2. Connect to Azure SQL Database
# MAGIC 3. Create schema if not exists
# MAGIC 4. Create table with proper column types

# COMMAND ----------

try:
    # Get Schema from Processed Data
    logger.info(f"Reading schema from processed data: {processed_data_path}")
    processed_df = spark.read.option("header", "true").csv(processed_data_path)
    schema = processed_df.schema

    if not schema:
        raise Exception("Failed to get schema from processed data")

    logger.info(f"Schema fields: {[f.name for f in schema.fields]}")

    # Connect to Azure SQL Database
    logger.info(f"Connecting to Azure SQL: {sql_server}")

    # Connection string for Azure SQL
    conn_str = (
        f"Driver={{ODBC Driver 18 for SQL Server}};"
        f"Server=tcp:{sql_server},1433;"
        f"Database={sql_database};"
        f"Uid={sql_username};"
        f"Pwd={sql_password};"
        f"Encrypt=yes;"
        f"TrustServerCertificate=no;"
        f"Connection Timeout=30;"
    )

    conn = pyodbc.connect(conn_str)
    conn.autocommit = True
    cursor = conn.cursor()

    # Create Schema if Not Exists
    logger.info(f"Creating schema if not exists: {sql_schema}")
    cursor.execute(f"""
        IF NOT EXISTS (SELECT * FROM sys.schemas WHERE name = '{sql_schema}')
        BEGIN
            EXEC('CREATE SCHEMA [{sql_schema}]')
        END
    """)

    # Generate and Execute CREATE TABLE DDL
    ddl = create_table_ddl(sql_schema, sql_table, schema)

    logger.info("Executing CREATE TABLE statement:")
    logger.info(ddl)

    cursor.execute(ddl)

    cursor.close()
    conn.close()

    logger.info("Schema creation completed successfully")

except Exception as e:
    logger.error(f"Error in job execution: {str(e)}")
    raise e

logger.info("Manage SQL schema job completed successfully.")
