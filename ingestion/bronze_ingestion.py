from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType
from pyspark.sql.types import IntegerType
from pyspark.sql.types import StringType
from pyspark.sql.types import StructField
from pyspark.sql.types import StructType

try:
	import yaml
except ModuleNotFoundError:
	yaml = None


PROJECT_ROOT = Path(__file__).resolve().parents[1]
WORKSPACE_ROOT = PROJECT_ROOT.parent
CONFIG_PATH = PROJECT_ROOT / "config" / "pipeline_config.yaml"


def load_config() -> dict:
	default_config = {
		"paths": {
			"raw": "project/data/raw",
			"bronze": "project/data/bronze",
		}
	}

	if yaml is None or not CONFIG_PATH.exists():
		return default_config

	with CONFIG_PATH.open("r", encoding="utf-8") as f:
		loaded = yaml.safe_load(f) or {}

	paths = loaded.get("paths", {})
	if "raw" not in paths or "bronze" not in paths:
		return default_config

	return loaded


def resolve_data_path(config_path: str) -> Path:
	normalized = config_path.replace("\\", "/")
	stripped = normalized[8:] if normalized.startswith("project/") else normalized

	candidates = [
		WORKSPACE_ROOT / normalized,
		PROJECT_ROOT / normalized,
		WORKSPACE_ROOT / stripped,
		PROJECT_ROOT / stripped,
	]

	for candidate in candidates:
		if candidate.exists():
			return candidate

	return candidates[0]


def build_spark() -> SparkSession:
	return (
		SparkSession.builder.appName("Bronze Layer Creation")
		.config("spark.sql.adaptive.enabled", "true")
		.config("spark.sql.adaptive.coalescePartitions.enabled", "true")
		.config("spark.sql.warehouse.dir", "file:///tmp/spark-warehouse")
		.config("spark.hadoop.fs.defaultFS", "file:///")
		.config("spark.hadoop.hadoop.security.authentication", "simple")
		.config("spark.hadoop.user.name", "spark")
		.getOrCreate()
	)


def ingest_csv(
	spark: SparkSession,
	source_path: Path,
	target_path: Path,
	schema: StructType,
	dataset_name: str,
	partition_cols: list[str] | None = None,
	transform_fn=None,
) -> None:
	if not source_path.exists():
		raise FileNotFoundError(f"Missing input file for {dataset_name}: {source_path}")

	df = (
		spark.read.option("header", "true")
		.option("mode", "PERMISSIVE")
		.schema(schema)
		.csv(str(source_path))
	)

	if transform_fn:
		df = transform_fn(df)

	df = df.withColumn("ingestion_date", F.current_date())

	writer = df.write.mode("overwrite")
	if partition_cols:
		writer = writer.partitionBy(*partition_cols)

	writer.parquet(str(target_path))
	print(f"[bronze] {dataset_name}: {df.count()} records")


def ingest_logs(spark: SparkSession, source_path: Path, target_path: Path) -> None:
	if not source_path.exists():
		raise FileNotFoundError(f"Missing input file for logs: {source_path}")

	logs_schema = StructType(
		[
			StructField("timestamp", StringType(), True),
			StructField("service", StringType(), True),
			StructField("status_code", IntegerType(), True),
			StructField("response_time_ms", IntegerType(), True),
		]
	)

	df = (
		spark.read.option("multiLine", "true")
		.option("mode", "PERMISSIVE")
		.schema(logs_schema)
		.json(str(source_path))
	)

	df = (
		df.withColumn("log_date", F.to_date("timestamp"))
		.withColumn("ingestion_date", F.current_date())
	)

	(
		df.write.mode("overwrite")
		.partitionBy("service", "log_date")
		.parquet(str(target_path))
	)
	print(f"[bronze] logs: {df.count()} records")


def run_bronze_ingestion() -> None:
	config = load_config()
	raw_base = resolve_data_path(config["paths"]["raw"])
	bronze_base = resolve_data_path(config["paths"]["bronze"])
	bronze_base.mkdir(parents=True, exist_ok=True)

	spark = build_spark()
	print(f"[bronze] raw input: {raw_base}")
	print(f"[bronze] output:    {bronze_base}")

	customers_schema = StructType(
		[
			StructField("customer_id", IntegerType(), True),
			StructField("name", StringType(), True),
			StructField("region", StringType(), True),
			StructField("signup_date", StringType(), True),
			StructField("updated_at", StringType(), True),
		]
	)

	products_schema = StructType(
		[
			StructField("product_id", IntegerType(), True),
			StructField("product_name", StringType(), True),
			StructField("category", StringType(), True),
			StructField("price", DoubleType(), True),
		]
	)

	transactions_schema = StructType(
		[
			StructField("transaction_id", IntegerType(), True),
			StructField("customer_id", IntegerType(), True),
			StructField("product_id", IntegerType(), True),
			StructField("amount", DoubleType(), True),
			StructField("transaction_date", StringType(), True),
			StructField("status", StringType(), True),
			StructField("channel", StringType(), True),
		]
	)

	ingest_csv(
		spark=spark,
		source_path=raw_base / "customers.csv",
		target_path=bronze_base / "customers",
		schema=customers_schema,
		dataset_name="customers",
		partition_cols=["region"],
	)

	ingest_csv(
		spark=spark,
		source_path=raw_base / "products.csv",
		target_path=bronze_base / "products",
		schema=products_schema,
		dataset_name="products",
		partition_cols=["category"],
	)

	ingest_csv(
		spark=spark,
		source_path=raw_base / "transactions.csv",
		target_path=bronze_base / "transactions",
		schema=transactions_schema,
		dataset_name="transactions",
		partition_cols=["transaction_year_month"],
		transform_fn=lambda df: df.withColumn(
			"transaction_year_month",
			F.date_format(F.to_date("transaction_date"), "yyyy-MM"),
		),
	)

	ingest_logs(
		spark=spark,
		source_path=raw_base / "logs" / "app_logs.json",
		target_path=bronze_base / "logs",
	)

	spark.stop()
	print("[bronze] complete")


if __name__ == "__main__":
	run_bronze_ingestion()
