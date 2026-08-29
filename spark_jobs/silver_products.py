from pyspark.sql.functions import (
    col,
    trim,
    when
)
from spark_config import create_spark_session
from spark_logger import get_spark_logger

logger = get_spark_logger(__name__)

BRONZE_PATH = (
    "/home/puru-khedre/Desktop/"
    "Intermediate-Assessment/"
    "data/bronze/products"
)

SILVER_PATH = (
    "/home/puru-khedre/Desktop/"
    "Intermediate-Assessment/"
    "data/silver/products"
)


def process_products(spark):
    logger.info(
        "Starting Silver products transformation"
    )

    df = spark.read.parquet(
        BRONZE_PATH
    )

    logger.info(
        "Products Bronze records: %d",
        df.count()
    )

    for column in df.columns:
        df = df.withColumnRenamed(
            column,
            column.strip().lower()
        )

    string_columns = [
        field.name
        for field in df.schema.fields
        if field.dataType.simpleString() == "string"
    ]

    for column_name in string_columns:
        df = df.withColumn(
            column_name,
            trim(col(column_name))
        )

    for column_name in string_columns:
        df = df.withColumn(
            column_name,
            when(
                col(column_name).isNull()
                | (trim(col(column_name)) == ""),
                "Unknown"
            ).otherwise(
                col(column_name)
            )
        )

    if "product_id" in df.columns:
        df = df.filter(
            col("product_id").isNotNull()
        )

        before_count = df.count()

        df = df.dropDuplicates(
            ["product_id"]
        )

        after_count = df.count()

        logger.info(
            "Product duplicates removed: %d",
            before_count - after_count
        )

        df = df.repartition(
            8,
            "product_id"
        )

    (
        df.write
        .mode("overwrite")
        .parquet(SILVER_PATH)
    )

    logger.info(
        "Silver products written: %s",
        SILVER_PATH
    )


if __name__ == "__main__":
    spark = create_spark_session(
        "SilverProducts"
    )
    try:
        process_products(spark)
    finally:
        spark.stop()