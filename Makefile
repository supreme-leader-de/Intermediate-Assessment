.PHONY: help setup generate ingest spark fraud gold all clean shell

help:
	@echo "🚀 Intermediate Assessment Pipeline Commands"
	@echo "make setup     - Build Docker image"
	@echo "make generate  - Generate raw data"
	@echo "make ingest    - Run ingestion"
	@echo "make spark     - Bronze to Silver"
	@echo "make fraud     - Fraud Detection"
	@echo "make gold      - Build Gold layer"
	@echo "make all       - Run full pipeline"
	@echo "make shell     - Enter container"

setup:
	docker compose build --no-cache

generate:
	docker compose run --rm spark python data-generators/generate_data.py

ingest:
	docker compose run --rm spark python -m ingestion.ingest

spark:
	docker compose run --rm spark spark-submit spark_jobs/bronze_to_silver.py

fraud:
	docker compose run --rm spark spark-submit spark_jobs/fraud_detection.py

gold:
	docker compose run --rm spark spark-submit spark_jobs/silver_to_gold.py

all:
	docker compose run --rm spark bash scripts/run_pipeline.sh

clean:
	rm -rf data/bronze/* data/silver/* data/gold/* logs/*.log 2>/dev/null || true
	@echo "🧹 Cleaned output folders"

shell:
	docker compose run --rm spark bash