from pyspark.sql.functions import (
    col,
    trim,
    lower,
    when,
    to_timestamp,
    to_date,
    year,
    month,
    broadcast,
    count
)
from pyspark.sql.window import (
    Window
)
from pyspark.sql.functions import (
    row_number
)
from spark_config import create_spark_session
from spark_logger import get_spark_logger

logger = get_spark_logger(__name__)

TRANSACTION_BRONZE = (
    "/home/puru-khedre/Desktop/"
    "Intermediate-Assessment/"
    "data/bronze/transactions"
)

CUSTOMER_SILVER = (
    "/home/puru-khedre/Desktop/"
    "Intermediate-Assessment/"
    "data/silver/customers"
)

PRODUCT_SILVER = (
    "/home/puru-khedre/Desktop/"
    "Intermediate-Assessment/"
    "data/silver/products"
)

TRANSACTION_SILVER = (
    "/home/puru-khedre/Desktop/"
    "Intermediate-Assessment/"
    "data/silver/transactions"
)


def process_transactions(spark):
    logger.info(
        "Starting Silver transactions transformation"
    )

    transactions = spark.read.parquet(
        TRANSACTION_BRONZE
    )

    customers = spark.read.parquet(
        CUSTOMER_SILVER
    )

    products = spark.read.parquet(
        PRODUCT_SILVER
    )

    logger.info(
        "Transactions records: %d",
        transactions.count()
    )

    for column in transactions.columns:
        transactions = transactions.withColumnRenamed(
            column,
            column.strip().lower()
        )

    string_columns = [
        field.name
        for field in transactions.schema.fields
        if field.dataType.simpleString() == "string"
    ]

    for column_name in string_columns:
        transactions = transactions.withColumn(
            column_name,
            trim(col(column_name))
        )

    for column_name in string_columns:
        transactions = transactions.withColumn(
            column_name,
            when(
                col(column_name).isNull()
                | (trim(col(column_name)) == ""),
                "Unknown"
            ).otherwise(
                col(column_name)
            )
        )

    required_columns = []

    if "transaction_id" in transactions.columns:
        required_columns.append("transaction_id")

    if "customer_id" in transactions.columns:
        required_columns.append("customer_id")

    if required_columns:
        transactions = transactions.dropna(
            subset=required_columns
        )

    if "transaction_time" in transactions.columns:
        transactions = transactions.withColumn(
            "transaction_time",
            to_timestamp(
                col("transaction_time")
            )
        )
    elif "transaction_date" in transactions.columns:
        transactions = transactions.withColumn(
            "transaction_date",
            to_date(
                col("transaction_date")
            )
        )

    if "transaction_id" in transactions.columns:
        before_count = transactions.count()

        if "transaction_time" in transactions.columns:
            window_spec = (
                Window
                .partitionBy("transaction_id")
                .orderBy(
                    col("transaction_time").desc()
                )
            )

            transactions = (
                transactions
                .withColumn(
                    "_row_number",
                    row_number().over(window_spec)
                )
                .filter(
                    col("_row_number") == 1
                )
                .drop("_row_number")
            )
        else:

            transactions = transactions.dropDuplicates(
                ["transaction_id"]
            )

        after_count = transactions.count()

        logger.info(
            "Transaction duplicates removed: %d",
            before_count - after_count
        )

    if "customer_id" in customers.columns:
        customer_columns = [
            column
            for column in [
                "customer_id",
                "region",
                "age",
                "gender"
            ]
            if column in customers.columns
        ]

        customers = customers.select(
            *customer_columns
        )

    if "product_id" in products.columns:
        product_columns = [
            column
            for column in [
                "product_id",
                "product_name",
                "category",
                "price"
            ]
            if column in products.columns
        ]

        products = products.select(
            *product_columns
        )

    if ("customer_id" in transactions.columns and "customer_id" in customers.columns):
        transactions = transactions.join(
            customers,
            on="customer_id",
            how="left"
        )

        logger.info(
            "Customer join completed"
        )

    if ("product_id" in transactions.columns and "product_id" in products.columns):
        transactions = transactions.join(
            broadcast(products),
            on="product_id",
            how="left"
        )

        logger.info(
            "Product broadcast join completed"
        )

    if "customer_id" in transactions.columns:
        skew_df = (
            transactions
            .groupBy("customer_id")
            .agg(
                count("*").alias(
                    "transaction_count"
                )
            )
            .orderBy(
                col("transaction_count").desc()
            )
        )

        logger.info(
            "Top customer transaction counts:"
        )

        skew_df.show(
            10,
            truncate=False
        )

    if "transaction_time" in transactions.columns:
        transactions = (
            transactions
            .withColumn(
                "year",
                year(col("transaction_time"))
            )
            .withColumn(
                "month",
                month(col("transaction_time"))
            )
        )

        transactions = transactions.repartition(
            16,
            "year",
            "month"
        )
    elif "transaction_date" in transactions.columns:
        transactions = (
            transactions
            .withColumn(
                "year",
                year(col("transaction_date"))
            )
            .withColumn(
                "month",
                month(col("transaction_date"))
            )
        )

        transactions = transactions.repartition(
            16,
            "year",
            "month"
        )

    writer = (
        transactions.write
        .mode("overwrite")
    )

    if (
        "year" in transactions.columns
        and "month" in transactions.columns
    ):

        writer = writer.partitionBy(
            "year",
            "month"
        )

    writer.parquet(
        TRANSACTION_SILVER
    )

    logger.info(
        "Silver transactions written: %s",
        TRANSACTION_SILVER
    )


if __name__ == "__main__":
    spark = create_spark_session(
        "SilverTransactions"
    )
    try:
        process_transactions(spark)
    finally:
        spark.stop()