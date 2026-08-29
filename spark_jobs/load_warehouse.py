from pyspark.sql import SparkSession


spark = (
    SparkSession.builder
    .appName("LoadWarehouse")
    .getOrCreate()
)


JDBC_URL = "jdbc:postgresql://localhost:5432/intermediate_ass_db"

PROPERTIES = {
    "user": "postgres",
    "password": "newpassword123",
    "driver": "org.postgresql.Driver"
}

customers = spark.read.parquet(
    "data/silver/customers"
)

products = spark.read.parquet(
    "data/silver/products"
)

transactions = spark.read.parquet(
    "data/silver/transactions"
)

customers.write.jdbc(
    url=JDBC_URL,
    table="warehouse.dim_customer",
    mode="append",
    properties=PROPERTIES
)

products.write.jdbc(
    url=JDBC_URL,
    table="warehouse.dim_product",
    mode="append",
    properties=PROPERTIES
)

transactions.write.jdbc(
    url=JDBC_URL,
    table="warehouse.dim_transaction",
    mode="append",
    properties=PROPERTIES
)