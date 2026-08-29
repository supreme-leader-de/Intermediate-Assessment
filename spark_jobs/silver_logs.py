from pyspark.sql.functions import (
    col,
    trim,
    when,
    to_timestamp
)
from spark_config import create_spark_session
from spark_logger import get_spark_logger

logger = get_spark_logger(__name__)

BRONZE_PATH = (
    "/home/puru-khedre/Desktop/"
    "Intermediate-Assessment/"
    "data/bronze/logs"
)

SILVER_PATH = (
    "/home/puru-khedre/Desktop/"
    "Intermediate-Assessment/"
    "data/silver/logs"
)


def process_logs(spark):
    logger.info(
        "Starting Silver logs transformation"
    )

    df = spark.read.parquet(
        BRONZE_PATH
    )

    logger.info(
        "Logs Bronze records: %d",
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

    timestamp_candidates = [
        "timestamp",
        "log_timestamp",
        "event_time",
        "created_at"
    ]

    for column_name in timestamp_candidates:
        if column_name in df.columns:
            df = df.withColumn(
                column_name,
                to_timestamp(
                    col(column_name)
                )
            )
            break


    if "log_id" in df.columns:
        before_count = df.count()
        df = df.dropDuplicates(
            ["log_id"]
        )
        after_count = df.count()
        logger.info(
            "Log duplicates removed: %d",
            before_count - after_count
        )

    df = df.repartition(8)

    (
        df.write
        .mode("overwrite")
        .parquet(SILVER_PATH)
    )

    logger.info(
        "Silver logs written: %s",
        SILVER_PATH
    )


if __name__ == "__main__":
    spark = create_spark_session(
        "SilverLogs"
    )
    try:
        process_logs(spark)
    finally:
        spark.stop()