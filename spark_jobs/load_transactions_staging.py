from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp

spark = (
    SparkSession.builder
    .appName("LoadTransactionsStaging")
    .getOrCreate()
)

SILVER_PATH = (
    "data/silver/transactions"
)

POSTGRES_URL = (
    "jdbc:postgresql://localhost:5432/intermediate_ass_db"
)

POSTGRES_PROPERTIES = {
    "user": "postgres",
    "password": "newpassword123",
    "driver": "org.postgresql.Driver"
}

print("Reading Silver transactions...")
df = spark.read.parquet(SILVER_PATH)
print("Records before processing:", df.count())
df.printSchema()

df = (
    df
    .withColumn(
        "product_id",
        col("product_id").cast("long")
    )
    .withColumn(
        "customer_id",
        col("customer_id").cast("long")
    )
    .withColumn(
        "transaction_id",
        col("transaction_id").cast("string")
    )
    .withColumn(
        "amount",
        col("amount").cast("double")
    )
    .withColumn(
        "transaction_date",
        to_timestamp(col("transaction_date"))
    )
    .withColumn(
        "price",
        col("price").cast("double")
    )
    .withColumn(
        "year",
        col("year").cast("integer")
    )
    .withColumn(
        "month",
        col("month").cast("integer")
    )
)

df = df.filter(
    col("transaction_id").isNotNull()
)

df = df.filter(
    col("customer_id").isNotNull()
)

df = df.filter(
    col("product_id").isNotNull()
)

df = df.filter(
    col("amount").isNotNull()
)

df = (
    df
    .fillna({
        "status": "UNKNOWN",
        "channel": "UNKNOWN",
        "region": "UNKNOWN",
        "product_name": "UNKNOWN",
        "category": "UNKNOWN"
    })
)

before_dedup = df.count()

df = df.dropDuplicates(
    ["transaction_id"]
)

after_dedup = df.count()

print(
    "Duplicates removed:",
    before_dedup - after_dedup
)

print(
    "Records after processing:",
    after_dedup
)

df = df.select(
    "product_id",
    "customer_id",
    "transaction_id",
    "amount",
    "transaction_date",
    "status",
    "channel",
    "region",
    "product_name",
    "category",
    "price",
    "year",
    "month"
)

print("Writing to staging.transactions...")

(
    df.write
    .format("jdbc")
    .option("url", POSTGRES_URL)
    .option("dbtable", "staging.transactions")
    .option(
        "user",
        POSTGRES_PROPERTIES["user"]
    )
    .option(
        "password",
        POSTGRES_PROPERTIES["password"]
    )
    .option(
        "driver",
        POSTGRES_PROPERTIES["driver"]
    )
    .mode("append")
    .save()
)


print(
    "Transactions loaded successfully."
)

spark.stop()