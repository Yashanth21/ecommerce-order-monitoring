
from pyspark.sql import SparkSession

from src.transformations.gold import transform_gold


def main():

    # Initialize Spark session
    spark = SparkSession.builder.getOrCreate()

    # Run Gold transformation
    transform_gold(spark)

    print("Gold job completed successfully!")


if __name__ == "__main__":
    main()
