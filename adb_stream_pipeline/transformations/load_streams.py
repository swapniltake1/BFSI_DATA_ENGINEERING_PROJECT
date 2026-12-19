from pyspark import pipelines as dp
from pyspark.sql.functions import  *
from pyspark.sql.types import *


# Event Hubs configuration
EH_NAMESPACE                    = "swap-eventhub"
EH_NAME                         = "data-event"

#connections
EH_CONN_STR = spark.conf.get("connection_string")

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
  comment="Raw transactions events from Event Hubs for BFSI Pipeline"
)
def raw_stream():
    df = spark.readStream.format("kafka")\
                        .options(**KAFKA_OPTIONS)\
                        .load()


    #converting values to STRING

    df = df.withColumn("txn", col("value").cast("string"))

    return df
  
