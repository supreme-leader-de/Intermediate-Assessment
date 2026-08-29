import time

from reader import read_csv, read_json
from validator import DataValidator
from writer import DataWriter
from metrics import create_metrics
from logger import get_logger


logger = get_logger(__name__)


RAW_BASE_PATH = (
    "/home/puru-khedre/Desktop/"
    "Intermediate-Assessment/"
    "data/raw"
)

LOGS_PATH = (
    "/home/puru-khedre/Desktop/"
    "Intermediate-Assessment/"
    "data/logs/app_logs.json"
)

BRONZE_PATH = (
    "/home/puru-khedre/Desktop/"
    "Intermediate-Assessment/"
    "data/bronze"
)


DATASETS = {

    "customers": {
        "path": f"{RAW_BASE_PATH}/customers.csv",
        "format": "csv"
    },

    "products": {
        "path": f"{RAW_BASE_PATH}/products.csv",
        "format": "csv"
    },

    "transactions": {
        "path": f"{RAW_BASE_PATH}/transactions.csv",
        "format": "csv"
    },

    "logs": {
        "path": LOGS_PATH,
        "format": "json"
    }
}


def process_dataset(dataset_name, config):

    start_time = time.time()

    path = config["path"]
    file_format = config["format"]

    logger.info(
        "Starting ingestion: %s",
        dataset_name
    )

    records_read = 0
    records_written = 0

    try:

        # ====================================================
        # 1. READ
        # ====================================================

        logger.info(
            "Reading dataset: %s",
            dataset_name
        )

        if file_format == "csv":

            df = read_csv(path)

        elif file_format == "json":

            df = read_json(path)

        else:

            raise ValueError(
                f"Unsupported file format: {file_format}"
            )

        records_read = len(df)

        logger.info(
            "Records read for %s: %d",
            dataset_name,
            records_read
        )

        # ====================================================
        # 2. VALIDATE
        # ====================================================

        validator = DataValidator()

        validation_result = (
            validator.validate_dataframe(
                df=df,
                dataset_name=dataset_name
            )
        )

        logger.info(
            "Validation result for %s: %s",
            dataset_name,
            validation_result
        )

        # ====================================================
        # 3. WRITE BRONZE
        # ====================================================

        writer = DataWriter()

        output_file = writer.write_bronze(
            df=df,
            output_path=BRONZE_PATH,
            dataset_name=dataset_name
        )

        records_written = len(df)

        logger.info(
            "Records written for %s: %d",
            dataset_name,
            records_written
        )

        # ====================================================
        # 4. METRICS
        # ====================================================

        processing_time = (
            time.time() - start_time
        )

        metrics = create_metrics(
            dataset=dataset_name,
            records_read=records_read,
            records_written=records_written,
            processing_time_seconds=processing_time,
            status="SUCCESS"
        )

        logger.info(
            "Ingestion metrics: %s",
            metrics
        )

        logger.info(
            "Ingestion completed successfully: %s",
            output_file
        )

        return {
            "dataset": dataset_name,
            "status": "SUCCESS",
            "records_read": records_read,
            "records_written": records_written,
            "output": output_file
        }

    except Exception:

        processing_time = (
            time.time() - start_time
        )

        logger.exception(
            "Ingestion failed: %s",
            dataset_name
        )

        create_metrics(
            dataset=dataset_name,
            records_read=records_read,
            records_written=records_written,
            processing_time_seconds=processing_time,
            status="FAILED"
        )

        return {
            "dataset": dataset_name,
            "status": "FAILED",
            "records_read": records_read,
            "records_written": records_written
        }


def main():

    logger.info(
        "========== INGESTION PIPELINE STARTED =========="
    )

    results = []

    for dataset_name, config in DATASETS.items():

        result = process_dataset(
            dataset_name=dataset_name,
            config=config
        )

        results.append(result)

    # ========================================================
    # FINAL SUMMARY
    # ========================================================

    logger.info(
        "========== INGESTION SUMMARY =========="
    )

    for result in results:

        logger.info(
            "%s | status=%s | read=%d | written=%d",
            result["dataset"],
            result["status"],
            result["records_read"],
            result["records_written"]
        )

    logger.info(
        "========== INGESTION PIPELINE COMPLETED =========="
    )


if __name__ == "__main__":

    main()