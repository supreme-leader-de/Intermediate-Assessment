from pyspark.sql import SparkSession


spark = (
    SparkSession.builder
    .appName("InspectSilverTransactions")
    .getOrCreate()
)

SILVER_PATH = "data/silver/transactions"

df = spark.read.parquet(SILVER_PATH)

print("========== TRANSACTIONS ==========")

df.printSchema()

print("Record count:", df.count())

print("Columns:")
for column in df.columns:
    print(column)

print("Sample data:")
df.show(10, truncate=False)

spark.stop()
