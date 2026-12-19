"""
Raw ingestion of BFSI transaction events from Azure Event Hubs (Kafka protocol).

The Event Hubs connection string is read from the Databricks secret scope
`bfsi-pipeline` (key `eventhub-connection-string`) - never from code or
pipeline settings.
"""

from pyspark import pipelines as dp
from pyspark.sql import functions as F

# Event Hubs configuration (non-sensitive values from pipeline settings)
EH_NAMESPACE = spark.conf.get("EH_NAMESPACE")
EH_NAME = spark.conf.get("EH_NAME")
SECRET_SCOPE = spark.conf.get("secret_scope", "bfsi-pipeline")
SECRET_KEY = spark.conf.get("eventhub_secret_key", "eventhub-connection-string")

EH_CONN_STR = dbutils.secrets.get(scope=SECRET_SCOPE, key=SECRET_KEY)

# Kafka Consumer configuration

KAFKA_OPTIONS = {
  "kafka.bootstrap.servers"  : f"{EH_NAMESPACE}.servicebus.windows.net:9093",
  "subscribe"                : EH_NAME,
  "kafka.sasl.mechanism"     : "PLAIN",
  "kafka.security.protocol"  : "SASL_SSL",
  "kafka.sasl.jaas.config"   : f"kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required username=\"$ConnectionString\" password=\"{EH_CONN_STR}\";",
  "kafka.request.timeout.ms" : 10000,
  "kafka.session.timeout.ms" : 10000,
  "maxOffsetsPerTrigger"     : 10000,
  "failOnDataLoss"           : 'true',
  "startingOffsets"          : 'earliest'
}


@dp.table(
  name="raw_stream",
  comment="Raw transactions events from Event Hubs for BFSI Pipeline"
)
def raw_stream():
    df = spark.readStream.format("kafka")\
                        .options(**KAFKA_OPTIONS)\
                        .load()


    #converting values to STRING

    df = df.withColumn("txn", F.col("value").cast("string"))

    return df
  
