# Data Engineering Assessment – Mini Data Platform

## 📌 Project Overview

This project implements a **production-oriented mini data platform** for processing transaction, customer, product, application log, and streaming data.

The platform follows a **RAW → BRONZE → SILVER → GOLD** architecture and demonstrates:

* Python-based data ingestion
* Schema validation and error handling
* PySpark transformations
* Data deduplication and cleansing
* SCD Type 2 customer dimension
* PostgreSQL data warehouse
* Fraud detection
* Kafka-based streaming simulation
* Spark Structured Streaming
* Window aggregations and watermarking
* Data quality checks
* Analytical Gold datasets
* Pipeline orchestration
* Logging and monitoring

---

## 🏗️ Architecture

```text
                    RAW DATA
                       │
          ┌────────────┼────────────┐
          │            │            │
       Customers    Products    Transactions
          │            │            │
          └────────────┼────────────┘
                       │
                       ▼
              Python Ingestion
                       │
                       ▼
                    BRONZE
                 Parquet Files
                       │
                       ▼
                   PySpark
                       │
                       ▼
                    SILVER
          ┌────────────┼─────────────┐
          │            │             │
     Customers     Products     Transactions
          │            │             │
          └────────────┼─────────────┘
                       │
             ┌─────────┴─────────┐
             │                   │
             ▼                   ▼
       Fraud Detection      PostgreSQL
                                 │
                                 ▼
                         Data Warehouse
                         Star Schema
                                 │
                                 ▼
                              GOLD
                                 │
                ┌────────────────┼────────────────┐
                │                │                │
          Daily Sales      Customer Sales    Product Sales
          Region Sales     Monthly Sales     Business KPIs
          Top Customers    Top Products
```

### Streaming Architecture

```text
Streaming JSON Batches
        │
        ▼
      Kafka
        │
        │ transactions_stream
        ▼
Spark Structured Streaming
        │
        ├── Schema Enforcement
        ├── Watermark
        ├── Window Aggregation
        ├── Late Data Handling
        └── Deduplication
        │
        ▼
Streaming Analytics
```

---

## 📂 Project Structure

```text
Intermediate-Assessment/
│
├── config/
│   ├── config.yaml
│   ├── config_loader.py
│   └── logger.py
│
├── data-generators/
│   ├── generate_customers.py
│   ├── generate_products.py
│   ├── generate_transactions.py
│   ├── generate_logs.py
│   └── generate_streaming_batches.py
│
├── data/
│   ├── raw/
│   │   ├── customers.csv
│   │   ├── products.csv
│   │   ├── transactions.csv
│   │   └── streaming/
│   │       ├── batch_001.json
│   │       ├── batch_002.json
│   │       └── ...
│   │
│   ├── bronze/
│   ├── silver/
│   └── gold/
│
├── ingestion/
│   ├── main.py
│   ├── reader.py
│   ├── writer.py
│   ├── validator.py
│   ├── metrics.py
│   └── logger.py
│
├── spark_jobs/
│   ├── run_silver.py
│   ├── silver_customers.py
│   ├── silver_products.py
│   ├── silver_transactions.py
│   ├── silver_logs.py
│   ├── load_customer_staging.py
│   ├── load_transactions_staging.py
│   ├── load_warehouse.py
│   └── spark_config.py
│
├── fraud/
│   └── fraud_detection.py
│
├── streaming/
│   ├── producer.py
│   └── spark_streaming.py
│
├── warehouse/
│   └── sql/
│       ├── 01_create_schema.sql
│       ├── 02_dim_customer.sql
│       ├── 03_dim_product.sql
│       ├── 04_dim_date.sql
│       ├── 05_fact_transaction.sql
│       ├── 06_indexes.sql
│       ├── 07_analytics.sql
│       ├── 07_create_staging_transactions.sql
│       ├── 08_staging_customer.sql
│       ├── 09_scd_initial_load.sql
│       └── 10_detect_customer_changes.sql
│
├── gold/
│   └── sql/
│       ├── 00_create_schema.sql
│       ├── 01_daily_sales.sql
│       ├── 02_customer_sales.sql
│       ├── 03_product_sales.sql
│       ├── 04_region_sales.sql
│       ├── 05_monthly_sales.sql
│       ├── 06_top_customers.sql
│       ├── 07_top_products.sql
│       └── 08_business_kpis.sql
│
├── quality/
│   ├── data_quality.sql
│   └── gold_quality.sql
│
├── orchestration/
│   └── run_pipeline.py
│
├── docker-compose.yml
├── .env
├── .gitignore
└── README.md
```

---

# ⚙️ Technologies Used

| Technology                 | Purpose                       |
| -------------------------- | ----------------------------- |
| Python                     | Data generation and ingestion |
| Pandas                     | Initial data processing       |
| PySpark                    | Large-scale transformations   |
| PostgreSQL                 | Data warehouse                |
| Apache Kafka               | Streaming ingestion           |
| Spark Structured Streaming | Real-time processing          |
| Docker                     | Infrastructure                |
| SQL                        | Warehouse and analytics       |
| Git                        | Version control               |

---

# 🔄 Data Pipeline

## 1. Data Generation

Synthetic datasets are generated using scripts inside:

```text
data-generators/
```

Datasets include:

* Customers
* Products
* Transactions
* Application logs
* Streaming transaction batches

---

## 2. Data Ingestion

Python ingestion pipeline:

```text
data/raw
   ↓
Schema Validation
   ↓
Error Handling
   ↓
Metrics & Logging
   ↓
data/bronze
```

The ingestion layer handles:

* CSV/JSON input
* Schema validation
* Invalid records
* Logging
* Ingestion metrics
* Bronze Parquet generation

---

## 3. Silver Transformation

PySpark processes Bronze data and creates Silver datasets.

Transformations include:

* Duplicate removal
* Null handling
* Data type standardization
* Data cleansing
* Join optimization
* Partitioning
* Handling skewed keys

Output:

```text
data/silver/
```

---

## 4. Fraud Detection

Fraud detection identifies suspicious transaction behavior using transaction-level patterns.

The fraud pipeline detects:

* Abnormal transaction amounts
* Transaction spikes
* Suspicious customer activity
* High-frequency transaction patterns

Fraud results are stored separately for further analysis.

---

# 🗄️ Data Warehouse

PostgreSQL is used as the warehouse.

The warehouse follows a **Star Schema**.

```text
                 dim_customer
                      │
                      │
dim_product ─── fact_transaction ─── dim_date
                      │
                      │
                 Analytics
```

### Dimensions

* `dim_customer`
* `dim_product`
* `dim_date`

### Fact

* `fact_transaction`

The customer dimension implements **SCD Type 2** to maintain historical customer changes.

SCD fields include concepts such as:

```text
effective_from
effective_to
is_current
```

---

# 📊 Gold Layer

The Gold layer contains business-ready analytical datasets.

Implemented analytics include:

* Daily sales
* Customer sales
* Product sales
* Regional sales
* Monthly sales
* Top customers
* Top products
* Business KPIs

Location:

```text
gold/sql/
```

---

# 📡 Streaming Pipeline

Streaming transaction data is simulated using JSON batch files:

```text
data/raw/streaming/
```

Example:

```text
batch_001.json
batch_002.json
batch_003.json
...
```

Kafka topic:

```text
transactions_stream
```

The streaming pipeline uses:

* Apache Kafka
* Spark Structured Streaming
* Event-time processing
* Window aggregations
* Watermarking
* Late-arriving event handling
* Streaming checkpoints

---

# 🐳 Infrastructure

Docker Compose is used to run infrastructure components.

Services include:

```text
PostgreSQL
Kafka
Kafka UI
Airflow
Airflow PostgreSQL
```

Start services:

```bash
docker compose up -d
```

Check services:

```bash
docker compose ps
```

---

# 🔧 Environment Configuration

Create/update `.env`:

```env
POSTGRES_DB=intermediate_ass_db
POSTGRES_USER=postgres
POSTGRES_PASSWORD=newpassword123
POSTGRES_PORT=5433

KAFKA_PORT=9092
KAFKA_UI_PORT=8081
AIRFLOW_PORT=8080
```

---

# 🚀 How To Run

## 1. Clone Repository

```bash
git clone <your-repository-url>
cd Intermediate-Assessment
```

---

## 2. Create Virtual Environment

```bash
python3 -m venv venv
```

Activate it:

```bash
source venv/bin/activate
```

---

## 3. Install Dependencies

Install the required Python packages:

```bash
pip install pandas pyspark pyyaml kafka-python psycopg2-binary
```

---

## 4. Start Infrastructure

```bash
docker compose up -d
```

Verify:

```bash
docker compose ps
```

---

## 5. Generate Data

Run the data generators if raw data needs to be regenerated:

```bash
python3 data-generators/generate_customers.py
python3 data-generators/generate_products.py
python3 data-generators/generate_transactions.py
python3 data-generators/generate_logs.py
python3 data-generators/generate_streaming_batches.py
```

---

## 6. Run Complete Batch Pipeline

The complete batch pipeline can be executed using:

```bash
python3 orchestration/run_pipeline.py
```

The pipeline executes:

```text
Ingestion
   ↓
Bronze
   ↓
Silver
   ↓
Fraud Detection
   ↓
PostgreSQL Warehouse
   ↓
Gold Analytics
   ↓
Data Quality Checks
```

Pipeline execution status and duration are printed at the end.

---

# 📡 Run Streaming Pipeline

### Create Kafka Topic

```bash
docker exec de_kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --if-not-exists \
  --topic transactions_stream \
  --partitions 3 \
  --replication-factor 1
```

Check topics:

```bash
docker exec de_kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --list
```

### Start Producer

```bash
python3 streaming/producer.py
```

### Start Spark Streaming

In another terminal:

```bash
python3 streaming/spark_streaming.py
```

The streaming job consumes events from:

```text
transactions_stream
```

and performs event-time window processing with watermarking.

---

# 🔍 Data Quality

Data quality checks are implemented in:

```text
quality/data_quality.sql
quality/gold_quality.sql
```

Checks include validation of:

* Null values
* Duplicate records
* Referential integrity
* Invalid values
* Gold layer consistency

---

# 📝 Logging

Pipeline logs are maintained for monitoring and troubleshooting.

Example:

```text
logs/ingestion.log
```

The ingestion layer records:

* Records processed
* Successful records
* Failed records
* Validation failures
* Processing information

---

# ⚡ Performance Considerations

The project considers common Data Engineering performance requirements:

* Parquet columnar storage
* Partitioned datasets
* Spark transformations
* Deduplication
* Broadcast joins where applicable
* Data skew handling
* PostgreSQL indexes
* Incremental processing
* Kafka partitions
* Streaming checkpoints
* Event-time processing

---

# 🔐 Git Workflow

Development was performed using a feature branch instead of directly working on `main`.

Example:

```bash
git checkout -b feature/data-engineering-assessment
```

Commits are kept focused around logical project changes.

Generated datasets and large Parquet outputs are excluded using `.gitignore`.

---

# 🎯 Key Outcomes

This project demonstrates an end-to-end Data Engineering workflow:

```text
Data Generation
      ↓
Python Ingestion
      ↓
Bronze Data
      ↓
PySpark Transformation
      ↓
Silver Data
      ↓
Fraud Detection
      ↓
PostgreSQL Warehouse
      ↓
Gold Analytics
```

Alongside the batch pipeline:

```text
Streaming JSON
      ↓
Kafka
      ↓
Spark Structured Streaming
      ↓
Window Aggregation
      ↓
Watermark / Late Data Handling
      ↓
Streaming Analytics
```

The implementation focuses on **scalability, data quality, fault handling, reproducibility, and production-oriented Data Engineering practices**.
