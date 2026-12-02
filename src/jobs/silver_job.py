
from pyspark.sql import SparkSession

from src.transformations.silver import transform_silver


def main():

    # Initialize Spark session
    spark = SparkSession.builder.getOrCreate()

    # Run Silver transformation
    transform_silver(spark)

    print("Silver job completed successfully!")


if __name__ == "__main__":
    main()
