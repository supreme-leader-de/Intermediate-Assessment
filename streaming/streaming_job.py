from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

CONFIG_PATH = Path(__file__).resolve().parents[1] / "config" / "pipeline_config.yaml"


def load_config():
    import yaml
    with open(CONFIG_PATH, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def resolve_project_path(project_dir: Path, configured_path: str) -> Path:
    normalized = configured_path.replace("\\", "/")
    if normalized.startswith("project/"):
        normalized = normalized[len("project/") :]
    return project_dir / normalized


def run_streaming_demo():
    config = load_config()

    project_dir = Path.cwd()
    source_path = resolve_project_path(project_dir, config["paths"]["streaming"])

    # Fallback for older config values.
    if not source_path.exists():
        source_path = project_dir / "data" / "raw" / "streaming_batches"

    if not source_path.exists():
        raise FileNotFoundError(f"Streaming source path not found: {source_path}")

    stream_cfg = config.get("streaming", {})
    checkpoint_path = resolve_project_path(
        project_dir,
        stream_cfg.get("checkpoint_location", "project/checkpoints/streaming_transactions"),
    )
    output_path = resolve_project_path(
        project_dir,
        stream_cfg.get("output_path", "project/data/gold/streaming_aggregates"),
    )
    watermark_delay = stream_cfg.get("watermark_delay", "10 minutes")
    window_duration = stream_cfg.get("window_duration", "1 minute")
    processing_time = stream_cfg.get("trigger_processing_time", "5 seconds")

    spark = (
        SparkSession.builder.appName("Streaming Transactions Aggregation")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.legacy.parquet.nanosAsLong", "true")
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        .getOrCreate()
    )

    static_df = spark.read.parquet(str(source_path))

    required_cols = {
        "transaction_id",
        "customer_id",
        "product_id",
        "amount",
        "transaction_date",
        "channel",
    }
    missing = required_cols.difference(set(static_df.columns))
    if missing:
        spark.stop()
        raise ValueError(f"Streaming input is missing required columns: {sorted(missing)}")

    input_schema = static_df.schema

    transaction_date_type = next(
        field.dataType for field in input_schema.fields if field.name == "transaction_date"
    )

    stream_df = (
        spark.readStream.format("parquet")
        .schema(input_schema)
        .option("maxFilesPerTrigger", 1)
        .load(str(source_path))
    )

    if isinstance(transaction_date_type, T.TimestampType):
        transaction_ts_col = F.col("transaction_date")
    elif isinstance(
        transaction_date_type,
        (
            T.LongType,
            T.IntegerType,
            T.ShortType,
            T.ByteType,
            T.DecimalType,
            T.DoubleType,
            T.FloatType,
        ),
    ):
        # Numeric epoch support:
        # - >= 1e17: nanoseconds
        # - >= 1e14: microseconds
        # - >= 1e11: milliseconds
        # - otherwise: seconds
        epoch_num = F.col("transaction_date").cast("double")
        epoch_seconds = (
            F.when(F.abs(epoch_num) >= F.lit(1e17), epoch_num / F.lit(1e9))
            .when(F.abs(epoch_num) >= F.lit(1e14), epoch_num / F.lit(1e6))
            .when(F.abs(epoch_num) >= F.lit(1e11), epoch_num / F.lit(1e3))
            .otherwise(epoch_num)
        )
        transaction_ts_col = F.timestamp_seconds(epoch_seconds.cast("long"))
    else:
        transaction_ts_col = F.to_timestamp("transaction_date")

    prepared = (
        stream_df.withColumn("transaction_ts", transaction_ts_col)
        .dropna(subset=["transaction_ts"])
        .withColumn("amount", F.col("amount").cast("double"))
    )

    agg = (
        prepared.withWatermark("transaction_ts", watermark_delay)
        .groupBy(
            F.window("transaction_ts", window_duration),
            F.col("channel"),
        )
        .agg(
            F.count("transaction_id").alias("transaction_count"),
            F.round(F.sum("amount"), 2).alias("sum_amount"),
            F.round(F.avg("amount"), 2).alias("avg_amount"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "channel",
            "transaction_count",
            "sum_amount",
            "avg_amount",
        )
    )

    # availableNow consumes all current files then stops automatically.
    query = (
        agg.writeStream.outputMode("append")
        .format("parquet")
        .option("checkpointLocation", str(checkpoint_path))
        .option("path", str(output_path))
        .trigger(availableNow=True)
        .start()
    )
    query.awaitTermination()

    result = spark.read.parquet(str(output_path)).orderBy("window_start", "channel")
    print("[streaming] Spark Structured Streaming aggregates:")
    result.show(20, truncate=False)
    print(f"[streaming] output path: {output_path}")
    print(f"[streaming] checkpoint: {checkpoint_path}")

    # Keep config value visible in logs even when availableNow is used.
    print(f"[streaming] configured trigger_processing_time: {processing_time}")

    spark.stop()
    print("[streaming] completed Spark streaming stage")


if __name__ == "__main__":
    run_streaming_demo()
