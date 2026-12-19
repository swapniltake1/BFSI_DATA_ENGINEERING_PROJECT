from pyspark import pipelines as dp
from pyspark.sql.functions import *

# =====================================================
# CONFIGURATION
# =====================================================

STORAGE_ACCOUNT = "swapstorageacc"
SOURCE_SCHEMA = "bfsi_practice"

SOURCE_BASE = (
    f"abfss://bronze@{STORAGE_ACCOUNT}.dfs.core.windows.net/"
    f"source_system=postgresql/schema={SOURCE_SCHEMA}"
)

TARGET_BASE = (
    f"abfss://bronze@{STORAGE_ACCOUNT}.dfs.core.windows.net/"
    "delta/postgresql"
)

# =====================================================
# ALL POSTGRESQL TABLES
# Add your actual 20+ table names here
# =====================================================

TABLES = [
    "accounts",
    "audit_logs",
    "beneficiaries",
    "branches",
    "card_transactions",
    "cards",
    "channels",
    "complaints",
    "credit_scores",
    "customers",
    "employees",
    "fixed_deposits",
    "insurance_claims",
    "insurance_policies",
    "investments",
    "kyc_records",
    "loan_payments",
    "loans",
    "merchants",
    "payment_orders",
    "products",
    "transactions"
]

# =====================================================
# REUSABLE TABLE REGISTRATION
# =====================================================

def create_bronze_table(table_name):

    source_path = f"{SOURCE_BASE}/table={table_name}/"

    target_path = f"{TARGET_BASE}/{table_name}"

    @dp.table(
        name=f"bfsi_data.bronze.{table_name}",
        comment=f"Bronze PostgreSQL table: {table_name}"
    )
    
    def bronze_ingestion():

        df = (
            spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "parquet")
            .option("cloudFiles.includeExistingFiles", "true")
            .load(source_path)
        )

        return (
            df
            .withColumn("_source_system", lit("postgresql"))
            .withColumn("_source_table", lit(table_name))
            .withColumn("_bronze_ingested_at", current_timestamp())
            .withColumn("_source_file", col("_metadata.file_path"))
        )

    return bronze_ingestion


# =====================================================
# REGISTER ALL TABLES
# =====================================================

for table_name in TABLES:
    create_bronze_table(table_name)