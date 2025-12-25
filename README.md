# Nash DataOps Azure Pipeline Code

Azure Synapse Spark notebooks for processing NYC FHV (For-Hire Vehicle) trip data.

## Overview

This repository contains PySpark notebooks that run on Azure Synapse Spark pools to:
1. Process raw trip data from ADLS Gen2
2. Validate data quality
3. Create Azure SQL Database schema
4. Load processed data to Azure SQL

## Architecture

```
ADLS Gen2 (raw/)          Azure Synapse Spark         Azure SQL Database
    |                            |                           |
    v                            v                           v
[Parquet/CSV] --> [Process Raw Data] --> [Validate] --> [Load to SQL]
                         |
                    [Processed/]
```

## Notebooks

| Notebook | Description |
|----------|-------------|
| `synapse_process_raw_data` | Reads raw Parquet, joins with taxi zone lookup, enriches with geographic/temporal dimensions |
| `synapse_validate_data` | Validates LocationIDs against master lookup table |
| `synapse_manage_sql_schema` | Creates schema and tables in Azure SQL Database |
| `synapse_load_data_to_sql` | Loads processed CSV data to Azure SQL via JDBC |

## File Formats

The notebooks directory contains two formats:
- **`.json`** - Synapse notebook format (used for deployment via Azure CLI)
- **`.py`** - Plain Python scripts (for local development and reference)

The CI/CD pipeline deploys the `.json` files to Synapse.

## Data Flow

1. **Raw Data** (Parquet) is stored in ADLS Gen2 `raw/` container
2. **Process Raw Data** enriches trip data with taxi zone information
3. **Processed Data** (CSV) is written to `processed/` container, partitioned by year/month/borough/zone
4. **Validate Data** checks all LocationIDs exist in master lookup
5. **Manage SQL Schema** creates the target table in Azure SQL
6. **Load Data to SQL** writes final data to Azure SQL Database

## Prerequisites

- Azure Synapse Workspace with Spark Pool
- Azure Data Lake Storage Gen2
- Azure SQL Database
- Terraform infrastructure from `nash-dataops-azure-terraform`

## Local Development

For local testing with PySpark:

```bash
pip install pyspark pyodbc azure-identity
```

## CI/CD

GitHub Actions workflow (`.github/workflows/azure-deploy.yml`):
- Deploys `.json` notebooks to Synapse on push to `develop` or `main`
- Optionally triggers the Synapse pipeline on `main` branch

### Required Secrets

| Secret | Description |
|--------|-------------|
| `AZURE_CREDENTIALS` | Azure service principal credentials (JSON) |
| `SYNAPSE_WORKSPACE_NAME` | Name of the Synapse workspace |

### AZURE_CREDENTIALS Format

Create a service principal and generate credentials:
```bash
az ad sp create-for-rbac --name "github-actions-dataops" \
  --role contributor \
  --scopes /subscriptions/{subscription-id}/resourceGroups/{resource-group} \
  --sdk-auth
```

The output JSON should be stored as `AZURE_CREDENTIALS` secret.

## Key Changes from AWS

| AWS Glue | Azure Synapse |
|----------|---------------|
| `GlueContext` | `SparkSession` |
| `getResolvedOptions()` | Notebook parameters (tagged cells) |
| `s3://bucket/path` | `abfss://container@account.dfs.core.windows.net/path` |
| `psycopg2` | `pyodbc` |
| Glue JDBC Connector | Spark JDBC |
| `.py` scripts | `.json` Synapse notebooks |
