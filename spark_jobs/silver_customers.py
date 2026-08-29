from pyspark.sql.functions import (
    col,
    trim,
    lower,
    when
)
from spark_config import create_spark_session
from spark_logger import get_spark_logger

logger = get_spark_logger(__name__)

BRONZE_PATH = (
    "/home/puru-khedre/Desktop/"
    "Intermediate-Assessment/"
    "data/bronze/customers"
)

SILVER_PATH = (
    "/home/puru-khedre/Desktop/"
    "Intermediate-Assessment/"
    "data/silver/customers"
)

def process_customers(spark):
    logger.info(
        "Starting Silver customers transformation"
    )

    df = spark.read.parquet(
        BRONZE_PATH
    )

    logger.info(
        "Customers Bronze records: %d",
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

    if "customer_id" in df.columns:
        df = df.filter(
            col("customer_id").isNotNull()
        )

    if "customer_id" in df.columns:
        before_count = df.count()
        df = df.dropDuplicates(
            ["customer_id"]
        )

        after_count = df.count()

        logger.info(
            "Customer duplicates removed: %d",
            before_count - after_count
        )

    if "customer_id" in df.columns:
        df = df.repartition(
            8,
            "customer_id"
        )

    (
        df.write
        .mode("overwrite")
        .parquet(SILVER_PATH)
    )

    logger.info(
        "Silver customers written: %s",
        SILVER_PATH
    )


if __name__ == "__main__":
    spark = create_spark_session(
        "SilverCustomers"
    )
    try:
        process_customers(spark)
    finally:
        spark.stop()