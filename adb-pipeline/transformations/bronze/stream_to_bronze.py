from pyspark import pipelines as dp
from pyspark.sql.functions import col, current_timestamp, from_json, to_timestamp, when
from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, StructField, StructType

# =====================================================
# TRANSACTION SCHEMA
# =====================================================

transaction_schema = StructType([
    StructField("transaction_id", LongType(), True),
    StructField("account_id", LongType(), True),
    StructField("transaction_time", StringType(), True),
    StructField("transaction_type", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("channel_id", IntegerType(), True),
    StructField("merchant_id", LongType(), True),
    StructField("reference_code", StringType(), True)
])


# =====================================================
# BRONZE TRANSACTION TABLE
# =====================================================

@dp.table(
    name="bfsi_data.bronze.bronze_transactions",
    comment="Structured BFSI transactions from Event Hubs"
)
def bronze_transactions():

    df = spark.readStream.table("bfsi_data.streaming.raw_stream")

    parsed_df = (
        df
        .withColumn(
            "decoded_payload",
            col("txn")
        )
        .withColumn(
            "transaction_data",
            from_json(
                col("decoded_payload"),
                transaction_schema
            )
        )
    )

    result = parsed_df.select(
        col("transaction_data.transaction_id").alias("transaction_id"),
        col("transaction_data.account_id").alias("account_id"),

        to_timestamp(
            col("transaction_data.transaction_time")
        ).alias("transaction_time"),

        col("transaction_data.transaction_type").alias("transaction_type"),
        col("transaction_data.amount").alias("amount"),
        col("transaction_data.channel_id").alias("channel_id"),
        col("transaction_data.merchant_id").alias("merchant_id"),
        col("transaction_data.reference_code").alias("reference_code"),

        col("topic").alias("_source_topic"),
        col("partition").alias("_source_partition"),
        col("offset").alias("_source_offset"),
        col("timestamp").alias("_event_timestamp"),

        current_timestamp().alias("_bronze_ingested_at"),

        when(
            col("transaction_data.transaction_id").isNotNull(),
            "VALID"
        ).otherwise("INVALID").alias("_record_status")
    )

    return result