import pandas as pd
from pathlib import Path

from logger import get_logger


logger = get_logger(__name__)


DATASETS = {
    "customers": {
        "path": "/home/puru-khedre/Desktop/Intermediate-Assessment/data/raw/customers.csv",
        "format": "csv",
    },

    "products": {
        "path": "/home/puru-khedre/Desktop/Intermediate-Assessment/data/raw/products.csv",
        "format": "csv",
    },

    "transactions": {
        "path": "/home/puru-khedre/Desktop/Intermediate-Assessment/data/raw/transactions.csv",
        "format": "csv",
    },

    "logs": {
        "path": "/home/puru-khedre/Desktop/Intermediate-Assessment/data/logs/app_logs.json",
        "format": "json",
    },
}


class DataValidator:

    # ========================================================
    # FILE VALIDATION
    # ========================================================

    def validate_file_exists(self, path):

        path = Path(path)

        if not path.exists():
            raise FileNotFoundError(
                f"File/path does not exist: {path}"
            )

        return True

    # ========================================================
    # READ DATASET
    # ========================================================

    def read_dataset(self, path, file_format):

        if file_format == "csv":

            return pd.read_csv(path)

        elif file_format == "json":

            return pd.read_json(
                path,
                lines=True
            )

        else:

            raise ValueError(
                f"Unsupported format: {file_format}"
            )

    # ========================================================
    # SCHEMA VALIDATION
    # ========================================================

    def validate_schema(
        self,
        df,
        expected_columns=None
    ):

        actual_columns = list(df.columns)

        # No expected schema provided
        if expected_columns is None:

            return {
                "valid": True,
                "actual_columns": actual_columns,
                "missing_columns": [],
                "unexpected_columns": [],
            }

        missing_columns = [
            column
            for column in expected_columns
            if column not in actual_columns
        ]

        unexpected_columns = [
            column
            for column in actual_columns
            if column not in expected_columns
        ]

        return {
            "valid": len(missing_columns) == 0,
            "actual_columns": actual_columns,
            "missing_columns": missing_columns,
            "unexpected_columns": unexpected_columns,
        }

    # ========================================================
    # NULL VALIDATION
    # ========================================================

    def validate_nulls(self, df):

        null_counts = df.isnull().sum()

        null_counts = {
            column: int(count)
            for column, count in null_counts.items()
            if count > 0
        }

        return null_counts

    # ========================================================
    # EMPTY RECORD VALIDATION
    # ========================================================

    def validate_empty_records(self, df):

        return int(
            df.isnull().all(axis=1).sum()
        )

    # ========================================================
    # DATAFRAME VALIDATION
    # ========================================================

    def validate_dataframe(
        self,
        df,
        dataset_name,
        expected_columns=None
    ):

        logger.info(
            "Starting dataframe validation: %s",
            dataset_name
        )

        try:

            # ------------------------------------------------
            # Schema
            # ------------------------------------------------

            schema_result = self.validate_schema(
                df,
                expected_columns
            )

            if schema_result["valid"]:

                logger.info(
                    "Schema validation passed: %s",
                    dataset_name
                )

            else:

                logger.error(
                    "Schema validation failed | "
                    "dataset=%s | missing=%s | unexpected=%s",
                    dataset_name,
                    schema_result["missing_columns"],
                    schema_result["unexpected_columns"]
                )

            # ------------------------------------------------
            # Null values
            # ------------------------------------------------

            null_errors = self.validate_nulls(df)

            if null_errors:

                logger.warning(
                    "Null values detected | "
                    "dataset=%s | nulls=%s",
                    dataset_name,
                    null_errors
                )

            else:

                logger.info(
                    "No null values found: %s",
                    dataset_name
                )

            # ------------------------------------------------
            # Empty records
            # ------------------------------------------------

            empty_records = self.validate_empty_records(
                df
            )

            if empty_records > 0:

                logger.warning(
                    "Empty records detected | "
                    "dataset=%s | count=%d",
                    dataset_name,
                    empty_records
                )

            else:

                logger.info(
                    "No completely empty records: %s",
                    dataset_name
                )

            # ------------------------------------------------
            # Overall result
            # ------------------------------------------------

            is_valid = (
                schema_result["valid"]
                and empty_records == 0
            )

            if is_valid:

                logger.info(
                    "Validation PASSED: %s",
                    dataset_name
                )

            else:

                logger.warning(
                    "Validation FAILED: %s",
                    dataset_name
                )

            return {
                "dataset": dataset_name,
                "records": len(df),
                "columns": len(df.columns),
                "schema_valid": schema_result["valid"],
                "null_counts": null_errors,
                "empty_records": empty_records,
                "is_valid": is_valid,
            }

        except Exception:

            logger.exception(
                "DataFrame validation error: %s",
                dataset_name
            )

            raise

    # ========================================================
    # COMPLETE FILE VALIDATION
    # ========================================================

    def validate_dataset(
        self,
        dataset_name,
        path,
        file_format,
        expected_columns=None
    ):

        logger.info(
            "Starting file validation: %s",
            dataset_name
        )

        try:

            self.validate_file_exists(path)

            df = self.read_dataset(
                path,
                file_format
            )

            logger.info(
                "Dataset loaded | "
                "dataset=%s | records=%d | columns=%d",
                dataset_name,
                len(df),
                len(df.columns)
            )

            return self.validate_dataframe(
                df=df,
                dataset_name=dataset_name,
                expected_columns=expected_columns
            )

        except Exception:

            logger.exception(
                "File validation failed: %s",
                dataset_name
            )

            return {
                "dataset": dataset_name,
                "records": 0,
                "columns": 0,
                "schema_valid": False,
                "null_counts": {},
                "empty_records": 0,
                "is_valid": False,
            }


# ============================================================
# STANDALONE VALIDATOR EXECUTION
# ============================================================

if __name__ == "__main__":

    validator = DataValidator()

    results = []

    for dataset_name, config in DATASETS.items():

        result = validator.validate_dataset(
            dataset_name=dataset_name,
            path=config["path"],
            file_format=config["format"]
        )

        results.append(result)

    logger.info("=" * 60)
    logger.info("VALIDATION SUMMARY")
    logger.info("=" * 60)

    for result in results:

        status = (
            "PASS"
            if result["is_valid"]
            else "FAIL"
        )

        logger.info(
            "%-15s → %s",
            result["dataset"],
            status
        )

    logger.info("=" * 60)