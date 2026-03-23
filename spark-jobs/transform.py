import os
from pathlib import Path

import pandas as pd

BASE_DIR = Path.cwd()
BRONZE_PATH = BASE_DIR / "data" / "bronze"
SILVER_PATH = BASE_DIR / "data" / "silver"

print(f"Reading from: {BRONZE_PATH}")
print(f"Writing to:   {SILVER_PATH}")

# Ensure output directories exist
(SILVER_PATH / "customers").mkdir(parents=True, exist_ok=True)
(SILVER_PATH / "logs").mkdir(parents=True, exist_ok=True)
(SILVER_PATH / "transactions").mkdir(parents=True, exist_ok=True)

# Customers SCD2
cust = pd.read_parquet(BRONZE_PATH / "customers")
cust["signup_date"] = pd.to_datetime(cust["signup_date"], errors="coerce")
cust["updated_at"] = pd.to_datetime(cust["updated_at"], errors="coerce")
cust = cust.sort_values(["customer_id", "updated_at"])
cust["effective_from"] = cust["updated_at"]
cust["effective_to"] = cust.groupby("customer_id")["updated_at"].shift(-1)
cust["effective_to"] = cust["effective_to"].fillna(pd.to_datetime("2262-04-11"))
cust["is_current"] = cust["effective_to"] == pd.to_datetime("2262-04-11")

cust = cust[~cust["customer_id"].isna()]

cust_silver = cust[["customer_id", "name", "region", "signup_date", "updated_at", "effective_from", "effective_to", "is_current"]]
cust_silver.to_parquet(SILVER_PATH / "customers" / "customers.parquet", index=False)
print(f"✓ Customers silver count: {len(cust_silver)}")

# Logs silver
logs_path = BRONZE_PATH / "app_logs"
if logs_path.exists():
    logs = pd.read_parquet(logs_path)
else:
    logs = pd.read_parquet(BRONZE_PATH / "logs")

logs["timestamp"] = pd.to_datetime(logs["timestamp"], errors="coerce")
logs = logs.dropna(subset=["timestamp"])
logs["status_category"] = logs["status_code"].apply(lambda x: "SUCCESS" if x < 400 else "CLIENT_ERROR" if x < 500 else "SERVER_ERROR")
logs["is_error"] = logs["status_code"] >= 400
logs["log_date"] = logs["timestamp"].dt.date
logs["hour"] = logs["timestamp"].dt.hour

logs_silver = logs[["timestamp", "service", "status_code", "status_category", "response_time_ms", "is_error", "log_date", "hour"]]
logs_silver.to_parquet(SILVER_PATH / "logs" / "logs.parquet", index=False)
print(f"✓ Logs silver count: {len(logs_silver)}")

# Transactions silver (dedupe)
if (BRONZE_PATH / "transactions").exists():
    tx = pd.read_parquet(BRONZE_PATH / "transactions") if (BRONZE_PATH / "transactions" / "part-00000-*.parquet").exists() else pd.read_parquet(BRONZE_PATH / "transactions")
else:
    tx = pd.read_csv(BASE_DIR / "data" / "raw" / "transactions.csv")

if "transaction_date" in tx.columns:
    tx["transaction_date"] = pd.to_datetime(tx["transaction_date"], errors="coerce")

if "transaction_id" in tx.columns:
    tx = tx.drop_duplicates(subset=["transaction_id"])

if "amount" in tx.columns:
    tx["amount"] = pd.to_numeric(tx["amount"], errors="coerce").fillna(0)

if "customer_id" in tx.columns:
    tx["customer_id"] = tx["customer_id"].astype("Int64")

tx.to_parquet(SILVER_PATH / "transactions" / "transactions.parquet", index=False)
print(f"✓ Transactions silver count: {len(tx)}")

print("=== SILVER COMPLETE ===")

