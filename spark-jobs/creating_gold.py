import os
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def run_gold():
    base_dir = Path.cwd()
    silver_path = base_dir / "data" / "silver"
    gold_path = base_dir / "data" / "gold"

    os.makedirs(gold_path / "customer_metrics", exist_ok=True)
    os.makedirs(gold_path / "service_metrics", exist_ok=True)
    os.makedirs(gold_path / "regional_metrics", exist_ok=True)
    os.makedirs(gold_path / "transaction_metrics", exist_ok=True)

    spark = SparkSession.builder.appName("Gold Layer Creation").config("spark.sql.adaptive.enabled", "true").getOrCreate()

    print("Reading silver datasets from:", silver_path)
    customers = spark.read.parquet(str(silver_path / "customers"))
    logs = spark.read.parquet(str(silver_path / "logs"))
    transactions = spark.read.parquet(str(silver_path / "transactions"))

    # customer metrics
    customer_metrics = customers.groupBy("region").agg(
        F.countDistinct("customer_id").alias("total_customers"),
        F.sum(F.when(F.col("is_current") == True, 1).otherwise(0)).alias("current_customers"),
        F.avg("customer_age_days").alias("avg_customer_age_days")
    ).withColumn("snapshot_date", F.current_date())
    customer_metrics.write.mode("overwrite").parquet(str(gold_path / "customer_metrics"))

    # service metrics
    service_metrics = logs.groupBy("service").agg(
        F.count("*").alias("total_requests"),
        F.sum(F.when(F.col("is_error") == True, 1).otherwise(0)).alias("error_requests"),
        F.round(F.avg("response_time_ms"), 2).alias("avg_response_time_ms"),
        F.expr("percentile_approx(response_time_ms, 0.95)").alias("p95_response_time_ms")
    ).withColumn("error_rate_pct", F.round(F.col("error_requests") * 100.0 / F.col("total_requests"), 2)).withColumn("snapshot_date", F.current_date())
    service_metrics.write.mode("overwrite").parquet(str(gold_path / "service_metrics"))

    # transaction metrics
    tx = transactions.withColumn("transaction_date", F.to_date("transaction_date"))
    monthly_revenue = tx.filter(F.col("amount").isNotNull()).groupBy(F.year("transaction_date").alias("year"), F.month("transaction_date").alias("month")).agg(
        F.sum("amount").alias("monthly_revenue"),
        F.countDistinct("transaction_id").alias("total_transactions")
    ).orderBy("year", "month")
    monthly_revenue.write.mode("overwrite").parquet(str(gold_path / "transaction_metrics"))

    top_products = tx.groupBy("product_id").agg(
        F.sum("amount").alias("total_sales"),
        F.countDistinct("customer_id").alias("unique_customers")
    ).orderBy(F.desc("total_sales")).limit(50)
    top_products.write.mode("overwrite").parquet(str(gold_path / "top_products"))

    regional_revenue = tx.groupBy("region").agg(F.sum("amount").alias("regional_revenue"), F.countDistinct("customer_id").alias("active_customers")).orderBy(F.desc("regional_revenue"))
    regional_revenue.write.mode("overwrite").parquet(str(gold_path / "regional_metrics"))

    print("Gold layer complete")
    spark.stop()


if __name__ == "__main__":
    run_gold()

