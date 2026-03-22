from pyspark.sql.functions import col, count, sum as _sum
from pyspark.sql.functions import window

def detect_fraud(fact_df):
    """
    Detect fraudulent transactions using rule-based logic.

    Rules:
    1. High transaction amount
    2. High total spending per customer
    3. High number of transactions
    """

    # -----------------------------
    # 1. HIGH VALUE TRANSACTIONS
    # -----------------------------
    high_value_df = fact_df.filter(col("amount") > 5000) \
        .select("customer_id")


    # -----------------------------
    # 2. CUSTOMER TOTAL SPENDING
    # -----------------------------
    customer_spend_df = fact_df.groupBy("customer_id") \
        .agg(_sum("amount").alias("total_spent"))

    suspicious_spend_df = customer_spend_df.filter(
        col("total_spent") > 20000
    ).select("customer_id")


    # -----------------------------
    # 3. HIGH TRANSACTION COUNT
    # -----------------------------
    customer_txn_count_df = fact_df.groupBy("customer_id") \
        .agg(count("*").alias("txn_count"))

    high_freq_df = customer_txn_count_df.filter(
        col("txn_count") > 50
    ).select("customer_id")
# -----------------------------
# 4. SPIKE DETECTION (TIME-BASED)
# -----------------------------
    spike_df = fact_df.groupBy(
        window(col("transaction_date"), "5 minutes"),
        col("customer_id")
    ).agg(count("*").alias("txn_count"))

    spike_customers = spike_df.filter(
        col("txn_count") > 10
    ).select("customer_id")
    # -----------------------------
    # 4. COMBINE ALL FRAUD SIGNALS
    # -----------------------------
    fraud_customers_df = high_value_df \
    .union(suspicious_spend_df) \
    .union(high_freq_df) \
    .union(spike_customers) \
    .dropDuplicates()


    # -----------------------------
    # 5. GET FRAUD TRANSACTIONS
    # -----------------------------
    fraud_transactions_df = fact_df.join(
        fraud_customers_df,
        "customer_id",
        "inner"
    )


    return fraud_transactions_df