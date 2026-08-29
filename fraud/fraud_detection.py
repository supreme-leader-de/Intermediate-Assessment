from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql import SparkSession

from pathlib import Path
import sys


PROJECT_ROOT = Path(__file__).resolve().parent.parent

sys.path.append(
    str(PROJECT_ROOT / "spark_jobs")
)

def create_spark_session(app_name):
    return (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config(
            "spark.sql.shuffle.partitions",
            "8"
        )
        .config(
            "spark.sql.adaptive.enabled",
            "true"
        )
        .config(
            "spark.sql.adaptive.skewJoin.enabled",
            "true"
        )
        .getOrCreate()
    )

TRANSACTIONS_PATH = (
    PROJECT_ROOT
    / "data"
    / "silver"
    / "transactions"
)

FRAUD_OUTPUT_PATH = (
    PROJECT_ROOT
    / "data"
    / "silver"
    / "fraud"
)


def main():
    spark = create_spark_session(
        "Fraud Detection"
    )

    print("=" * 70)
    print("STARTING FRAUD DETECTION")
    print("=" * 70)

    df = spark.read.parquet(
        str(TRANSACTIONS_PATH)
    )

    print(
        f"Transactions loaded: {df.count()}"
    )

    df = df.withColumn(
        "transaction_date",
        F.to_timestamp(
            "transaction_date"
        )
    )

    high_value_threshold = 5000

    df = df.withColumn(
        "high_value_flag",
        F.when(
            F.col("amount") > high_value_threshold,
            1
        ).otherwise(0)
    )

    customer_window = (
        Window
        .partitionBy("customer_id")
        .orderBy(
            F.col("transaction_date")
            .cast("timestamp")
        )
        .rangeBetween(
            -86400,
            0
        )
    )

    df = df.withColumn(
        "transactions_24h",
        F.count("*").over(
            customer_window
        )
    )

    df = df.withColumn(
        "transaction_spike_flag",
        F.when(
            F.col("transactions_24h") >= 10,
            1
        ).otherwise(0)
    )

    customer_total_window = (
        Window
        .partitionBy("customer_id")
    )

    df = df.withColumn(
        "customer_total_amount",
        F.sum("amount").over(
            customer_total_window
        )
    )

    df = df.withColumn(
        "suspicious_customer_flag",
        F.when(
            F.col("customer_total_amount") >= 50000,
            1
        ).otherwise(0)
    )

    df = df.withColumn(
        "fraud_score",
        (
            F.col("high_value_flag")
            + F.col("transaction_spike_flag")
            + F.col("suspicious_customer_flag")
        )
    )

    df = df.withColumn(
        "is_fraud",
        F.when(
            F.col("fraud_score") >= 2,
            True
        ).otherwise(False)
    )

    df = df.withColumn(
        "fraud_reason",
        F.concat_ws(
            ", ",
            F.when(
                F.col("high_value_flag") == 1,
                F.lit("HIGH_VALUE")
            ),
            F.when(
                F.col("transaction_spike_flag") == 1,
                F.lit("TRANSACTION_SPIKE")
            ),
            F.when(
                F.col("suspicious_customer_flag") == 1,
                F.lit("SUSPICIOUS_CUSTOMER")
            )
        )
    )

    fraud_df = df.filter(
        F.col("is_fraud") == True
    )

    fraud_df = fraud_df.select(
        "transaction_id",
        "customer_id",
        "amount",
        "transaction_date",
        "fraud_score",
        "fraud_reason"
    )

    (
        fraud_df
        .write
        .mode("overwrite")
        .partitionBy("fraud_score")
        .parquet(
            str(FRAUD_OUTPUT_PATH)
        )
    )

    total_fraud = fraud_df.count()

    print(
        f"Fraud records detected: {total_fraud}"
    )

    print(
        f"Fraud output: {FRAUD_OUTPUT_PATH}"
    )

    print("=" * 70)
    print("FRAUD DETECTION COMPLETED")
    print("=" * 70)

    spark.stop()


if __name__ == "__main__":
    main()