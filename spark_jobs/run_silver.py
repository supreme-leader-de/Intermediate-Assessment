from spark_config import create_spark_session
from silver_customers import process_customers
from silver_products import process_products
from silver_transactions import process_transactions
from silver_logs import process_logs

def main():
    spark = create_spark_session(
        "SilverLayerPipeline"
    )
    try:
        print(
            "\n========== CUSTOMERS =========="
        )
        process_customers(
            spark
        )
        print(
            "\n========== PRODUCTS =========="
        )
        process_products(
            spark
        )
        print(
            "\n========== TRANSACTIONS =========="
        )
        process_transactions(
            spark
        )
        print(
            "\n========== LOGS =========="
        )
        process_logs(
            spark
        )
        print(
            "\n========== SILVER PIPELINE COMPLETE =========="
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    main()