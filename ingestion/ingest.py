import sys
import os
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import pandas as pd
import yaml
import os
import logging
from datetime import datetime
from ingestion.schema import get_expected_schema

#Logging
logging.basicConfig(
    level=logging.INFO,
    filename='logs/ingestion.log',
    format='%(asctime)s - %(levelname)s - %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger(__name__)

# Loading Config file
with open("config/config.yaml", "r") as f:
    config = yaml.safe_load(f)


def ingest_table(table_name: str):
    """Ingest raw CSV → Bronze Parquet with validation"""
    logger.info(f"Starting ingestion for table: {table_name}")
    
    try:
        raw_path = config['paths']['raw'][table_name]
        df = pd.read_csv(raw_path)
        
        logger.info(f"Loaded {len(df):,} rows from {raw_path}")

        # Schema Validation
        expected_cols = get_expected_schema(table_name)
        missing_cols = [col for col in expected_cols if col not in df.columns]
        
        if missing_cols:
            logger.error(f"Schema violation in {table_name}. Missing: {missing_cols}")
            raise ValueError(f"Schema mismatch in {table_name}: {missing_cols}")

        # Data Quality Logging
        logger.info(f"Null values: {df.isnull().sum().to_dict()}")
        logger.info(f"Duplicate rows: {df.duplicated().sum():,}")

        # Add metadata columns
        df['load_date'] = datetime.now().strftime("%Y-%m-%d")
        df['ingestion_ts'] = datetime.now()

        # Write to Bronze Layer (Partitioned Parquet)
        bronze_base = config['paths']['bronze']
        output_path = f"{bronze_base}/{table_name}"
        os.makedirs(output_path, exist_ok=True)

        df.to_parquet(
            f"{output_path}/data.parquet",
            compression='snappy',
            index=False
        )

        logger.info(f"Successfully written to Bronze: {output_path}/data.parquet")
        print(f"{table_name} ingested successfully ({len(df):,} rows)")

    except Exception as e:
        logger.error(f"Failed to ingest {table_name}: {str(e)}")
        raise


if __name__ == "__main__":
    os.makedirs("logs", exist_ok=True)
    os.makedirs(config['paths']['bronze'], exist_ok=True)

    print("Starting Bronze Ingestion Layer...\n")
    
    ingest_table("customers")
    ingest_table("products")
    ingest_table("transactions")
    
    print("\nAll tables successfully ingested into Bronze Layer!")