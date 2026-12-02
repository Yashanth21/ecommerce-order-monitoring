
from pyspark.sql.functions import col, from_json
from delta.tables import DeltaTable

from src.utils.config import BRONZE_TABLE, SILVER_TABLE


def transform_silver(spark):

    # Read Bronze table
    bronze_df = spark.table(BRONZE_TABLE)

    # Define the expected order JSON structure
    order_schema = """
        order_id STRING,
        customer_id INT,
        product STRING,
        amount DOUBLE,
        status STRING,
        event_timestamp STRING
    """

    # Parse JSON data into structured columns
    silver_df = (
        bronze_df
        .withColumn(
            "parsed_order",
            from_json(col("order_data"), order_schema)
        )
        .select(
            "parsed_order.*",
            "kafka_timestamp",
            "topic",
            "partition",
            "offset"
        )
    )

    # Remove invalid records
    valid_df = (
        silver_df
        .filter(col("order_id").isNotNull())
        .filter(col("customer_id").isNotNull())
        .filter(col("amount") > 0)
    )

    # Remove duplicate order IDs within this batch
    valid_df = valid_df.dropDuplicates(["order_id"])

    # Create Silver table if it doesn't exist
    if not spark.catalog.tableExists(SILVER_TABLE):
        valid_df.write.format("delta").saveAsTable(SILVER_TABLE)

    else:
        # Insert only new order IDs
        target = DeltaTable.forName(spark, SILVER_TABLE)

        (
            target.alias("target")
            .merge(
                valid_df.alias("source"),
                "target.order_id = source.order_id"
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

    print("Silver transformation completed!")
