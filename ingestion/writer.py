from pathlib import Path
import logging
import pandas as pd


logger = logging.getLogger(__name__)


class DataWriter:

    def __init__(self, compression="snappy"):
        self.compression = compression

    def write_bronze(
        self,
        df: pd.DataFrame,
        output_path: str,
        dataset_name: str,
        partition_columns: list[str] | None = None,
    ) -> Path:

        if not isinstance(df, pd.DataFrame):
            raise TypeError(
                "df must be a pandas DataFrame"
            )

        if df.empty:
            raise ValueError(
                f"Cannot write empty DataFrame: {dataset_name}"
            )

        if not dataset_name:
            raise ValueError(
                "dataset_name cannot be empty"
            )

        if partition_columns:

            missing_columns = [
                column
                for column in partition_columns
                if column not in df.columns
            ]

            if missing_columns:
                raise ValueError(
                    f"Partition columns not found: "
                    f"{missing_columns}"
                )

        output_dir = Path(output_path) / dataset_name

        output_dir.mkdir(
            parents=True,
            exist_ok=True
        )

        temp_file = (
            output_dir
            / f"{dataset_name}.tmp.parquet"
        )

        final_file = (
            output_dir
            / f"{dataset_name}.parquet"
        )

        try:

            logger.info(
                "Writing Bronze dataset: %s",
                dataset_name
            )

            logger.info(
                "Records: %d",
                len(df)
            )

            df.to_parquet(
                temp_file,
                engine="pyarrow",
                compression=self.compression,
                index=False,
            )

            if final_file.exists():
                final_file.unlink()

            temp_file.rename(final_file)

            logger.info(
                "Bronze write completed: %s",
                final_file
            )

            return final_file

        except Exception:

            logger.exception(
                "Failed to write Bronze dataset: %s",
                dataset_name
            )

            if temp_file.exists():
                temp_file.unlink()

            raise