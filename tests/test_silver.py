import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json


def test_silver_filters_invalid_and_duplicate_orders():

    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("SilverUnitTest")
        .getOrCreate()
    )

    try:
        data = [
            ('{"order_id":"O101","customer_id":1,"product":"Laptop","amount":50000}',),
            ('{"order_id":"O102","customer_id":2,"product":"Mouse","amount":500}',),
            ('{"order_id":"O101","customer_id":1,"product":"Laptop","amount":50000}',),
            ('{"order_id":"O103","customer_id":3,"product":"Phone","amount":-100}',),
            ('{"order_id":null,"customer_id":4,"product":"Keyboard","amount":1000}',)
        ]

        bronze_df = spark.createDataFrame(data, ["order_data"])

        schema = """
            order_id STRING,
            customer_id INT,
            product STRING,
            amount DOUBLE
        """

        silver_df = (
            bronze_df
            .withColumn("parsed_order", from_json(col("order_data"), schema))
            .select("parsed_order.*")
            .filter(col("order_id").isNotNull())
            .filter(col("customer_id").isNotNull())
            .filter(col("amount") > 0)
            .dropDuplicates(["order_id"])
        )

        assert silver_df.count() == 2

        order_ids = {
            row["order_id"]
            for row in silver_df.collect()
        }

        assert order_ids == {"O101", "O102"}

    finally:
        spark.stop()
