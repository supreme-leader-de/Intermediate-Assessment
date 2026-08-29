from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("LoadCustomerStaging")
    .getOrCreate()
)

SILVER_PATH = "data/silver/customers"

JDBC_URL = "jdbc:postgresql://localhost:5432/intermediate_ass_db"

JDBC_PROPERTIES = {
    "user": "postgres",
    "password": "newpassword123",
    "driver": "org.postgresql.Driver"
}


print("Reading Silver customers...")

df = spark.read.parquet(SILVER_PATH)

print("Silver record count:", df.count())

df.printSchema()

df.write.jdbc(
    url=JDBC_URL,
    table="staging.customers",
    mode="overwrite",
    properties=JDBC_PROPERTIES
)

print("Customers loaded successfully into staging.customers")


spark.stop()