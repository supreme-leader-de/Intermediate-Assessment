import pandas as pd
from logger import get_logger


logger = get_logger(__name__)


def read_csv(file_path):

    try:

        logger.info(
            "Reading CSV file: %s",
            file_path
        )

        df = pd.read_csv(file_path)

        logger.info(
            "CSV read successfully: %s records",
            len(df)
        )

        return df

    except Exception:

        logger.exception(
            "Failed to read CSV file: %s",
            file_path
        )

        raise


def read_json(file_path):

    try:

        logger.info(
            "Reading JSON file: %s",
            file_path
        )

        df = pd.read_json(
            file_path,
            lines=True
        )

        logger.info(
            "JSON read successfully: %s records",
            len(df)
        )

        return df

    except Exception:

        logger.exception(
            "Failed to read JSON file: %s",
            file_path
        )

        raise