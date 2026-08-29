from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    to_timestamp,
    window,
    count,
    sum,
    avg
)
from pyspark.sql.types import (
    StructType,
    StructField,
    LongType,
    StringType,
    DoubleType
)

PROJECT_ROOT = Path(__file__).resolve().parent.parent

OUTPUT_PATH = (
    PROJECT_ROOT
    / "data"
    / "gold"
    / "streaming"
)

CHECKPOINT_PATH = (
    PROJECT_ROOT
    / "data"
    / "checkpoints"
    / "streaming"
)

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "transactions_stream"

spark = (
    SparkSession.builder
    .appName("TransactionStreamingAnalytics")
    .master("local[*]")
    .config(
        "spark.sql.shuffle.partitions",
        "8"
    )
    .config(
        "spark.sql.adaptive.enabled",
        "true"
    )
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

transaction_schema = StructType([

    StructField(
        "transaction_id",
        LongType(),
        True
    ),

    StructField(
        "customer_id",
        StringType(),
        True
    ),

    StructField(
        "product_id",
        StringType(),
        True
    ),

    StructField(
        "amount",
        DoubleType(),
        True
    ),

    StructField(
        "payment_method",
        StringType(),
        True
    ),

    StructField(
        "region",
        StringType(),
        True
    ),

    StructField(
        "event_time",
        StringType(),
        True
    )
])

print("=" * 70)
print("STARTING SPARK STRUCTURED STREAMING")
print("=" * 70)

kafka_df = (
    spark.readStream
    .format("kafka")
    .option(
        "kafka.bootstrap.servers",
        KAFKA_BOOTSTRAP_SERVERS
    )
    .option(
        "subscribe",
        KAFKA_TOPIC
    )
    .option(
        "startingOffsets",
        "earliest"
    )
    .option(
        "failOnDataLoss",
        "false"
    )
    .load()
)

json_df = kafka_df.select(

    from_json(
        col("value").cast("string"),
        transaction_schema
    ).alias("data")
)


transactions = (
    json_df
    .select("data.*")
    .withColumn(
        "event_time",
        to_timestamp(
            col("event_time")
        )
    )
)

transactions = transactions.filter(

    col("transaction_id").isNotNull()
    &
    col("customer_id").isNotNull()
    &
    col("amount").isNotNull()
    &
    col("event_time").isNotNull()
)

watermarked = (
    transactions
    .withWatermark(
        "event_time",
        "10 minutes"
    )
)

windowed_metrics = (
    watermarked
    .groupBy(
        window(
            col("event_time"),
            "10 minutes"
        ),
        col("region")
    )
    .agg(

        count("*").alias(
            "transaction_count"
        ),

        sum("amount").alias(
            "total_amount"
        ),

        avg("amount").alias(
            "average_amount"
        )
    )
)

result = windowed_metrics.select(

    col("window.start").alias(
        "window_start"
    ),

    col("window.end").alias(
        "window_end"
    ),

    col("region"),

    col("transaction_count"),

    col("total_amount"),

    col("average_amount")
)

query = (
    result.writeStream
    .format("parquet")
    .outputMode("append")
    .option(
        "path",
        str(OUTPUT_PATH)
    )
    .option(
        "checkpointLocation",
        str(CHECKPOINT_PATH)
    )
    .trigger(
        processingTime="10 seconds"
    )
    .start()
)


print(
    f"Streaming output: {OUTPUT_PATH}"
)

print(
    f"Checkpoint: {CHECKPOINT_PATH}"
)

print(
    f"Kafka topic: {KAFKA_TOPIC}"
)

print("=" * 70)
print("STREAMING QUERY STARTED")
print("=" * 70)


query.awaitTermination()