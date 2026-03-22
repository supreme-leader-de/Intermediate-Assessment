from pyspark.sql import SparkSession
from pyspark.sql.functions import col, window

# -----------------------------
# 1. CREATE SPARK SESSION
# -----------------------------
spark = SparkSession.builder \
    .appName("StreamingPipeline") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")


# -----------------------------
# 2. DEFINE SCHEMA (IMPORTANT)
# -----------------------------
from pyspark.sql.types import *

schema = StructType([
    StructField("transaction_id", LongType(), True),
    StructField("customer_id", LongType(), True),
    StructField("product_id", LongType(), True),
    StructField("amount", DoubleType(), True),
    StructField("transaction_date", StringType(), True),
    StructField("status", StringType(), True),
    StructField("channel", StringType(), True),
    StructField("year", IntegerType(), True),
    StructField("month", IntegerType(), True)
])


# -----------------------------
# 3. READ STREAM (CSV SOURCE)
# -----------------------------
stream_df = spark.readStream \
    .schema(schema) \
    .option("header", True) \
    .option("maxFilesPerTrigger", 1) \
    .csv("/data/raw/streaming_batches")

# -----------------------------
# 4. CLEAN DATA
# -----------------------------
stream_df = stream_df.dropna(
    subset=["transaction_id", "customer_id", "amount"]
)

stream_df = stream_df.withColumn(
    "event_time",
    col("transaction_date").cast("timestamp")
)

stream_df = stream_df.filter(col("event_time").isNotNull())
# -----------------------------
# 5. WATERMARK (LATE DATA)
# -----------------------------
stream_df = stream_df.withWatermark("event_time", "10 minutes")


# -----------------------------
# 6. WINDOW AGGREGATION
# -----------------------------
agg_df = stream_df.groupBy(
    window(col("event_time"), "5 minutes"),
    col("channel")
).sum("amount").withColumnRenamed("sum(amount)", "total_amount")


# -----------------------------
# 7. OUTPUT (CONSOLE)
# -----------------------------
query = agg_df.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", False) \
    .option("checkpointLocation", "/data/checkpoints/streaming") \
    .start()


query.awaitTermination()