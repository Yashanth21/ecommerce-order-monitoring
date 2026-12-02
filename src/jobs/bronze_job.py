
from pyspark.sql import SparkSession
from databricks.sdk.runtime import dbutils

from src.ingestion.bronze import ingest_bronze
from src.utils.config import KAFKA_BOOTSTRAP_SERVER


def main():

    # Initialize Spark session
    spark = SparkSession.builder.getOrCreate()

    # Retrieve Redpanda credentials securely
    username = dbutils.secrets.get(
        scope="ecommerce-secrets",
        key="redpanda-username"
    )

    password = dbutils.secrets.get(
        scope="ecommerce-secrets",
        key="redpanda-password"
    )

    # Run Bronze ingestion
    ingest_bronze(
        spark,
        username,
        password,
        KAFKA_BOOTSTRAP_SERVER
    )

    print("Bronze job completed successfully!")


if __name__ == "__main__":
    main()
