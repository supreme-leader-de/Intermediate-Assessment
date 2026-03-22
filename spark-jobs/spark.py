from pyspark.sql import SparkSession
from pyspark.sql.functions import col, broadcast

# -----------------------------
# 1. CREATE SPARK SESSION
# -----------------------------
spark = SparkSession.builder \
    .appName("DataPipeline") \
    .config("spark.sql.legacy.parquet.nanosAsLong", "true") \
    .getOrCreate()


# -----------------------------
# 2. READ BRONZE DATA
# -----------------------------
customers_df = spark.read.parquet("/data/bronze/customers")
products_df = spark.read.parquet("/data/bronze/products")
transactions_df = spark.read.parquet("/data/bronze/transactions")


from pyspark.sql.functions import max

# -----------------------------
# INCREMENTAL LOAD LOGIC
# -----------------------------
try:
    existing_df = spark.read.parquet("/data/gold/fact_transactions")
    last_date = existing_df.select(max("transaction_date")).collect()[0][0]
except:
    last_date = None

if last_date:
    transactions_df = transactions_df.filter(
        col("transaction_date") > last_date
    )
# -----------------------------
# 3. BASIC CLEANING (SILVER LAYER)
# -----------------------------

# ---- TRANSACTIONS ----
transactions_df = transactions_df.dropDuplicates(["transaction_id"])

transactions_df = transactions_df.dropna(
    subset=["transaction_id", "customer_id", "product_id"]
)

transactions_df = transactions_df.fillna({
    "amount": 0
})

transactions_df = transactions_df.withColumn(
    "amount", col("amount").cast("double")
)


# ---- CUSTOMERS ----
customers_df = customers_df.dropna(subset=["customer_id"])

customers_df = customers_df.fillna({
    "region": "Unknown"
})


# ---- PRODUCTS ----
products_df = products_df.dropna(subset=["product_id"])

products_df = products_df.fillna({
    "category": "Unknown",
    "price": 0
})


# -----------------------------
# 4. COLUMN PRUNING (OPTIMIZATION)
# -----------------------------
customers_df = customers_df.select("customer_id", "region")
products_df = products_df.select("product_id", "category")

transactions_df = transactions_df.select(
    "transaction_id", "customer_id", "product_id", "amount", "transaction_date"
)

# -----------------------------
# 5. OPTIMIZED JOIN 
# -----------------------------
fact_df = transactions_df \
    .join(
        broadcast(customers_df),
        "customer_id",
        "left"
    ) \
    .join(
        broadcast(products_df),
        "product_id",
        "left"
    )


# -----------------------------
# 6. HANDLE NULLS AFTER JOIN
# -----------------------------
fact_df = fact_df.fillna({
    "region": "Unknown",
    "category": "Unknown"
})


# -----------------------------
# 7. WRITE SILVER LAYER
# -----------------------------
transactions_df.write \
    .mode("append") \
    .parquet("/data/silver/transactions")

customers_df.write \
    .mode("append") \
    .parquet("/data/silver/customers")

products_df.write \
    .mode("append") \
    .parquet("/data/silver/products")


# -----------------------------
# 8. PARTITIONING (IMPORTANT)
# -----------------------------
fact_df = fact_df.repartition("region")


# -----------------------------
# 9. WRITE GOLD LAYER
# -----------------------------
fact_df.write \
    .mode("append") \
    .partitionBy("region") \
    .parquet("/data/gold/fact_transactions")


customers_df.write \
    .mode("append") \
    .parquet("/data/gold/dim_customers")

products_df.write \
    .mode("append") \
    .parquet("/data/gold/dim_products")
# -----------------------------
# 10. DEBUG / VALIDATION
# -----------------------------
print("Pipeline executed successfully")

fact_df.show(5)
fact_df.printSchema()

