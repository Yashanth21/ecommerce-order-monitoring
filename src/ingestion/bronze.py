
from src.utils.config import (
    KAFKA_TOPIC,
    BRONZE_TABLE,
    CHECKPOINT_PATH
)


def ingest_bronze(spark, username, password, bootstrap_server):

    # Build Kafka authentication configuration
    jaas_config = (
        'kafkashaded.org.apache.kafka.common.security.scram.ScramLoginModule '
        'required username="' + username +
        '" password="' + password + '";'
    )

    # Read streaming data from Redpanda
    orders_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_server)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("kafka.security.protocol", "SASL_SSL")
        .option("kafka.sasl.mechanism", "SCRAM-SHA-256")
        .option("kafka.sasl.jaas.config", jaas_config)
        .load()
    )

    # Convert Kafka key and value into strings
    bronze_stream = orders_stream.selectExpr(
        "CAST(key AS STRING) AS order_id",
        "CAST(value AS STRING) AS order_data",
        "topic",
        "partition",
        "offset",
        "timestamp AS kafka_timestamp"
    )

    # Write streaming data into Bronze Delta table
    query = (
        bronze_stream.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINT_PATH)
        .trigger(availableNow=True)
        .toTable(BRONZE_TABLE)
    )

    # Wait until available data has been processed
    query.awaitTermination()

    print("Bronze ingestion completed!")
