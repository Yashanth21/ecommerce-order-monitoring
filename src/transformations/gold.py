
from pyspark.sql.functions import count, sum, avg, round, col

from src.utils.config import (
    SILVER_TABLE,
    GOLD_SUMMARY_TABLE,
    GOLD_PRODUCT_TABLE
)


def transform_gold(spark):

    # Read Silver table
    silver_df = spark.table(SILVER_TABLE)

    # Calculate overall order metrics
    gold_summary = silver_df.agg(
        count("order_id").alias("total_orders"),
        round(sum("amount"), 2).alias("total_revenue"),
        round(avg("amount"), 2).alias("average_order_value")
    )

    # Calculate product-wise metrics
    product_metrics = (
        silver_df
        .groupBy("product")
        .agg(
            count("order_id").alias("total_orders"),
            round(sum("amount"), 2).alias("total_revenue")
        )
        .orderBy(col("total_revenue").desc())
    )

    # Save overall metrics
    gold_summary.write.format("delta") \
        .mode("overwrite") \
        .saveAsTable(GOLD_SUMMARY_TABLE)

    # Save product metrics
    product_metrics.write.format("delta") \
        .mode("overwrite") \
        .saveAsTable(GOLD_PRODUCT_TABLE)

    print("Gold transformation completed!")
