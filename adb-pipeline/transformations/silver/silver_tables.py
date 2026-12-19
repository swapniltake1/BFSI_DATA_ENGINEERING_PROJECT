"""
Bronze -> Silver (config-driven, registry in config/pipeline_config.json)

Per source table:
  silver_raw_<t>   temp view  : Auto Loader read of ADLS parquet + standardisation
  silver_stg_<t>   temp view  : validated rows (expect_all_or_drop / expect_all)
  silver.<t>       ST (SCD1)  : latest version per primary key (AUTO CDC)
  silver.<t>_history ST (SCD2): full change history (only when "scd2": true)
  silver.quarantine_records   : every rejected row, with the rules it failed

Real-time Event Hubs transactions are merged into silver.transactions by a
second AUTO CDC flow (latest version wins).
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from utilities.common import (
    MONEY_PRECISION, all_rules_pass, failed_rule_names, load_config,
    silver_schema, source_base_path, standardize_columns,
)

CFG = load_config()
SILVER = silver_schema()
SOURCE_BASE = source_base_path()
SOURCE_SYSTEM = CFG["source"]["source_system"]
QUARANTINE = f"{SILVER}.quarantine_records"

LINEAGE_COLUMNS = [
    "_source_ingestion_date", "_source_run_id", "_rescued_data", "_source_file",
    "_source_file_modified_at", "_source_system", "_silver_processed_at",
]
SEQUENCE = F.struct("_source_ingestion_date", "_source_file_modified_at")


# =====================================================
# QUARANTINE TABLE (fed by one append flow per source)
# =====================================================

dp.create_streaming_table(
    name=QUARANTINE,
    comment="Rows rejected by silver data quality rules: source table, failed rules, "
            "full record as JSON and lineage. Review and re-process from source.",
    table_properties={"quality": "silver", "layer": "quarantine"},
    cluster_by=["source_table", "quarantined_at"],
)


def register_quarantine_flow(source_table, raw_view, drop_rules):
    @dp.append_flow(target=QUARANTINE, name=f"quarantine_{source_table}")
    def quarantine():
        df = spark.readStream.table(raw_view)
        return (
            df.filter(~all_rules_pass(drop_rules))
              .select(
                  F.lit(source_table).alias("source_table"),
                  failed_rule_names(drop_rules).alias("failed_rules"),
                  F.to_json(F.struct(*[F.col(f"`{c}`") for c in df.columns])).alias("record_json"),
                  F.col("_source_system").alias("source_system"),
                  F.col("_source_file").alias("source_file"),
                  F.current_timestamp().alias("quarantined_at"),
              )
        )


# =====================================================
# FILE-BASED TABLES (daily on-prem PostgreSQL extract)
# =====================================================

def read_bronze_files(table_name):
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("rescuedDataColumn", "_rescued_data")
        .load(f"{SOURCE_BASE}/table={table_name}/")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_source_file_modified_at", F.col("_metadata.file_modification_time"))
    )


def register_silver_table(table_name, cfg):
    keys = cfg["keys"]
    raw_view = f"silver_raw_{table_name}"
    staging_view = f"silver_stg_{table_name}"
    target = f"{SILVER}.{table_name}"

    drop_rules = {f"pk_not_null_{k}": f"{k} IS NOT NULL" for k in keys}
    drop_rules.update(cfg.get("drop", {}))
    warn_rules = {"no_rescued_data": "_rescued_data IS NULL"}
    warn_rules.update(cfg.get("warn", {}))

    # 1) Standardised feed (all rows)
    @dp.temporary_view(name=raw_view, comment=f"Standardised bronze feed for {table_name}")
    def raw():
        return (
            standardize_columns(read_bronze_files(table_name))
            .withColumnRenamed("run_id", "_source_run_id")
            .withColumnRenamed("ingestion_date", "_source_ingestion_date")
            .withColumn("_source_system", F.lit(SOURCE_SYSTEM))
            .withColumn("_silver_processed_at", F.current_timestamp())
        )

    # 2) Validated rows only
    @dp.temporary_view(name=staging_view, comment=f"Validated bronze feed for {table_name}")
    @dp.expect_all_or_drop(drop_rules)
    @dp.expect_all(warn_rules)
    def staging():
        return spark.readStream.table(raw_view)

    # 3) Rejected rows -> quarantine
    register_quarantine_flow(table_name, raw_view, drop_rules)

    # 4) Current state (SCD Type 1)
    dp.create_streaming_table(
        name=target,
        comment=f"Silver {table_name}: cleansed, validated, latest version per {', '.join(keys)}",
        table_properties={"quality": "silver", "source_table": table_name, "scd_type": "1"},
        cluster_by=keys,
    )
    dp.create_auto_cdc_flow(
        target=target, source=staging_view, keys=keys,
        sequence_by=SEQUENCE, stored_as_scd_type=1,
    )

    # 5) Optional full history (SCD Type 2); lineage-only changes do not open a new version
    if cfg.get("scd2", False):
        history = f"{SILVER}.{table_name}_history"
        dp.create_streaming_table(
            name=history,
            comment=f"Silver {table_name} change history (SCD Type 2, __START_AT/__END_AT)",
            table_properties={"quality": "silver", "source_table": table_name, "scd_type": "2"},
            cluster_by=keys,
        )
        dp.create_auto_cdc_flow(
            target=history, source=staging_view, keys=keys,
            sequence_by=SEQUENCE, stored_as_scd_type=2,
            track_history_except_column_list=LINEAGE_COLUMNS,
        )


for _table, _cfg in CFG["silver_tables"].items():
    register_silver_table(_table, _cfg)


# =====================================================
# REAL-TIME TRANSACTIONS (Event Hubs) -> silver.transactions
# =====================================================

STREAM_SOURCE = CFG["stream"]["bronze_table"]
STREAM_TARGET = f"{SILVER}.{CFG['stream']['silver_target']}"
STREAM_DROP_RULES = {
    "valid_record_status": "_bronze_record_status = 'VALID'",
    "pk_not_null_transaction_id": "transaction_id IS NOT NULL",
    "valid_account": "account_id IS NOT NULL",
    "valid_event_date": "_source_ingestion_date IS NOT NULL",
}


@dp.temporary_view(name="silver_raw_transactions_eventhub",
                   comment="Event Hubs transactions aligned to the silver.transactions schema")
def silver_raw_transactions_eventhub():
    aligned = spark.readStream.table(STREAM_SOURCE).select(
        F.expr("try_cast(transaction_id AS INT)").alias("transaction_id"),
        F.expr("try_cast(account_id AS INT)").alias("account_id"),
        F.col("transaction_time"),
        F.col("transaction_type"),
        F.col("amount").cast(MONEY_PRECISION).alias("amount"),
        F.col("channel_id"),
        F.expr("try_cast(merchant_id AS INT)").alias("merchant_id"),
        F.col("reference_code"),
        # sequencing columns: same names, types and nullability as the file-based flow
        F.to_date("_event_timestamp").alias("_source_ingestion_date"),
        F.concat_ws(":", F.lit("eventhub"), "_source_topic",
                    F.col("_source_partition").cast("string"),
                    F.col("_source_offset").cast("string")).alias("_source_run_id"),
        F.lit(None).cast("string").alias("_rescued_data"),
        F.lit(None).cast("string").alias("_source_file"),
        F.coalesce("_event_timestamp", "_bronze_ingested_at", F.current_timestamp())
         .alias("_source_file_modified_at"),
        F.col("_record_status").alias("_bronze_record_status"),
    )
    return (
        standardize_columns(aligned)
        .withColumn("_source_system", F.lit("eventhub"))
        .withColumn("_silver_processed_at", F.current_timestamp())
    )


@dp.temporary_view(name="silver_stg_transactions_eventhub",
                   comment="Validated Event Hubs transactions")
@dp.expect_all_or_drop(STREAM_DROP_RULES)
@dp.expect_all({"positive_amount": "amount > 0"})
def silver_stg_transactions_eventhub():
    return spark.readStream.table("silver_raw_transactions_eventhub")


register_quarantine_flow("transactions_eventhub", "silver_raw_transactions_eventhub", STREAM_DROP_RULES)

dp.create_auto_cdc_flow(
    name="transactions_from_eventhub",
    target=STREAM_TARGET,
    source="silver_stg_transactions_eventhub",
    keys=["transaction_id"],
    sequence_by=SEQUENCE,
    except_column_list=["_bronze_record_status"],
    stored_as_scd_type=1,
)
