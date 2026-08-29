import sys
import os
import subprocess
from pathlib import Path
from datetime import datetime

PROJECT_ROOT = Path(__file__).resolve().parent.parent

# Allow imports from project root
sys.path.insert(0, str(PROJECT_ROOT))
from config.config_loader import load_config

config = load_config()

PYTHON = sys.executable

DB_HOST = str(config["database"]["host"])
DB_PORT = str(config["database"]["port"])
DB_USER = str(config["database"]["user"])
DB_NAME = str(config["database"]["name"])

PIPELINE_STATUS = []

def run_command(command, description, retries=3):
    for attempt in range(1, retries + 1):
        print("\n" + "=" * 70)
        print(description)
        print(f"Attempt {attempt}/{retries}")
        print("=" * 70)

        result = subprocess.run(
            command,
            cwd=PROJECT_ROOT,
            env=os.environ.copy()
        )

        if result.returncode == 0:
            print(
                f"\nSUCCESS: {description}"
            )

            PIPELINE_STATUS.append({
                "step": description,
                "status": "SUCCESS"
            })

            return True

        print(
            f"\nFAILED: {description}"
        )

        if attempt < retries:
            print(
                f"Retrying... "
                f"({attempt + 1}/{retries})"
            )
        else:
            PIPELINE_STATUS.append({
                "step": description,
                "status": "FAILED"
            })

            print(
                f"\nERROR: {description} "
                f"failed after {retries} attempts."
            )

            print_pipeline_summary()

            sys.exit(result.returncode)

    return False

def run_python_file(script_file, description):
    script_path = PROJECT_ROOT / script_file
    if not script_path.exists():
        print(
            f"\nPython file not found:"
            f"\n{script_path}"
        )

        PIPELINE_STATUS.append({
            "step": description,
            "status": "FAILED"
        })

        print_pipeline_summary()

        sys.exit(1)

    run_command(
        [
            PYTHON,
            str(script_path)
        ],
        description,
        retries=3
    )

def run_sql_file(sql_file):
    sql_path = PROJECT_ROOT / sql_file
    description = f"Running SQL: {sql_file}"

    if not sql_path.exists():
        print(
            f"\nSQL file not found:"
            f"\n{sql_path}"
        )

        PIPELINE_STATUS.append({
            "step": description,
            "status": "FAILED"
        })

        print_pipeline_summary()

        sys.exit(1)

    run_command(
        [
            "psql",
            "-h",
            DB_HOST,
            "-p",
            DB_PORT,
            "-U",
            DB_USER,
            "-d",
            DB_NAME,
            "-v",
            "ON_ERROR_STOP=1",
            "-f",
            str(sql_path)
        ],
        description,
        retries=3
    )

def print_pipeline_summary():

    print("\n")
    print("=" * 70)
    print("PIPELINE SUMMARY")
    print("=" * 70)

    for item in PIPELINE_STATUS:
        print(
            f"{item['status']:<10}"
            f"{item['step']}"
        )

    print("=" * 70)

def main():
    start_time = datetime.now()

    print("=" * 70)
    print("STARTING COMPLETE DATA ENGINEERING PIPELINE")
    print("=" * 70)
    try:
        run_python_file(
            "ingestion/main.py",
            "STEP 1 - RAW DATA INGESTION"
        )

        run_python_file(
            "spark_jobs/run_silver.py",
            "STEP 2 - SILVER DATA TRANSFORMATION"
        )

        run_python_file(
            "fraud/fraud_detection.py",
            "STEP 3 - FRAUD DETECTION"
        )

        run_sql_file(
            "warehouse/sql/01_create_schema.sql"
        )

        run_sql_file(
            "warehouse/sql/07_create_staging_transactions.sql"
        )

        run_sql_file(
            "warehouse/sql/08_staging_customer.sql"
        )

        run_sql_file(
            "warehouse/sql/02_dim_customer.sql"
        )

        run_sql_file(
            "warehouse/sql/03_dim_product.sql"
        )

        run_sql_file(
            "warehouse/sql/04_dim_date.sql"
        )

        run_sql_file(
            "warehouse/sql/09_scd_initial_load.sql"
        )

        run_sql_file(
            "warehouse/sql/10_detect_customer_changes.sql"
        )

        run_sql_file(
            "warehouse/sql/05_fact_transaction.sql"
        )

        run_sql_file(
            "warehouse/sql/06_indexes.sql"
        )

        run_sql_file(
            "warehouse/sql/07_analytics.sql"
        )

        run_sql_file(
            "gold/sql/00_create_schema.sql"
        )

        run_sql_file(
            "gold/sql/01_daily_sales.sql"
        )

        run_sql_file(
            "gold/sql/02_customer_sales.sql"
        )

        run_sql_file(
            "gold/sql/03_product_sales.sql"
        )

        run_sql_file(
            "gold/sql/04_region_sales.sql"
        )

        run_sql_file(
            "gold/sql/05_monthly_sales.sql"
        )

        run_sql_file(
            "gold/sql/06_top_customers.sql"
        )

        run_sql_file(
            "gold/sql/07_top_products.sql"
        )

        run_sql_file(
            "gold/sql/08_business_kpis.sql"
        )

        run_sql_file(
            "quality/data_quality.sql"
        )

        run_sql_file(
            "quality/gold_quality.sql"
        )

        end_time = datetime.now()

        duration = end_time - start_time

        print_pipeline_summary()

        print("\n" + "=" * 70)
        print("PIPELINE COMPLETED SUCCESSFULLY")
        print("=" * 70)

        print(f"Start time : {start_time}")
        print(f"End time   : {end_time}")
        print(f"Duration   : {duration}")

        print("=" * 70)
    except KeyboardInterrupt:
        print(
            "\n\nPipeline interrupted by user."
        )

        print_pipeline_summary()
        sys.exit(1)

    except Exception as error:
        print(
            f"\n\nUnexpected pipeline error: {error}"
        )
        print_pipeline_summary()
        sys.exit(1)

if __name__ == "__main__":
    main()