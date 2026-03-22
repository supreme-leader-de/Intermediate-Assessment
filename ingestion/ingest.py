import pandas as pd
import os
import glob

BASE_PATH = os.path.abspath("data/bronze")
RAW_PATH = "data/raw"
ERROR_PATH = "data/error"
METADATA_PATH = "data/metadata/processed_files.txt"

def log_metrics(name, total, good, bad):
    print(f"\n=== {name.upper()} METRICS ===")
    print(f"Total: {total}")
    print(f"Valid: {len(good)}")
    print(f"Corrupted: {len(bad)}")

# ---------------- CREATE FOLDERS ----------------
for folder in ["customers", "products", "transactions", "logs"]:
    os.makedirs(os.path.join(BASE_PATH, folder), exist_ok=True)

os.makedirs(ERROR_PATH, exist_ok=True)
os.makedirs("data/metadata", exist_ok=True)

# ---------------- LOAD PROCESSED FILES ----------------
if os.path.exists(METADATA_PATH):
    with open(METADATA_PATH, "r") as f:
        processed_files = set(f.read().splitlines())
else:
    processed_files = set()


def log_processed(file):
    with open(METADATA_PATH, "a") as f:
        f.write(file + "\n")


# ===================== CUSTOMERS =====================
df = pd.read_csv(f"{RAW_PATH}/customers.csv")

df["customer_id"] = pd.to_numeric(df["customer_id"], errors="coerce")
df["effective_from"] = pd.to_datetime(df["effective_from"], errors="coerce")

valid_regions = ["North","South","East","West","Central"]

bad = df[
    df["customer_id"].isna() |
    df["effective_from"].isna() |
    (~df["region"].isin(valid_regions))
]

good = df.drop(bad.index)
log_metrics("customers", len(df), good, bad)
bad.to_csv(f"{ERROR_PATH}/customers_bad.csv", index=False)

df = good

df["year"] = df["effective_from"].dt.year
df["month"] = df["effective_from"].dt.month

df.to_parquet(
    os.path.join(BASE_PATH, "customers"),
    partition_cols=["year", "month"],
    engine="pyarrow",
    index=False
)


# ===================== PRODUCTS =====================
df = pd.read_csv(f"{RAW_PATH}/products.csv")

df["product_id"] = pd.to_numeric(df["product_id"], errors="coerce")
df["price"] = pd.to_numeric(df["price"], errors="coerce")

bad = df[
    df["product_id"].isna() |
    df["price"].isna() |
    (df["price"] <= 0)
]

good = df.drop(bad.index)
log_metrics("products", len(df), good, bad)
bad.to_csv(f"{ERROR_PATH}/products_bad.csv", index=False)

df = good

df.to_parquet(
    os.path.join(BASE_PATH, "products"),
    partition_cols=["category"],
    engine="pyarrow",
    index=False
)


# ===================== TRANSACTIONS =====================
df = pd.read_csv(f"{RAW_PATH}/transactions.csv")

df["transaction_id"] = pd.to_numeric(df["transaction_id"], errors="coerce")
df["amount"] = pd.to_numeric(df["amount"], errors="coerce")
df["transaction_date"] = pd.to_datetime(df["transaction_date"], errors="coerce")

bad = df[
    df["transaction_id"].isna() |
    df["amount"].isna() |
    df["transaction_date"].isna() |
    (df["amount"] <= 0)
]

good = df.drop(bad.index)
log_metrics("transactions", len(df), good, bad)
bad.to_csv(f"{ERROR_PATH}/transactions_bad.csv", index=False)

df = good

df["year"] = df["transaction_date"].dt.year
df["month"] = df["transaction_date"].dt.month

df.to_parquet(
    os.path.join(BASE_PATH, "transactions"),
    partition_cols=["year", "month"],
    engine="pyarrow",
    index=False
)


# ===================== LOGS =====================
df = pd.read_json(f"{RAW_PATH}/app_logs.json")

df["timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce")
df["status_code"] = pd.to_numeric(df["status_code"], errors="coerce")

valid_status = [200, 201, 400, 500, 503]

bad = df[
    df["timestamp"].isna() |
    df["status_code"].isna() |
    (~df["status_code"].isin(valid_status))
]

good = df.drop(bad.index)
log_metrics("transactions", len(df), good, bad)
bad.to_csv(f"{ERROR_PATH}/logs_bad.csv", index=False)

df = good

df["year"] = df["timestamp"].dt.year
df["month"] = df["timestamp"].dt.month

df.to_parquet(
    os.path.join(BASE_PATH, "logs"),
    partition_cols=["year", "month"],
    engine="pyarrow",
    index=False
)


# ===================== STREAMING BATCHES =====================
STREAMING_PATH = f"{RAW_PATH}/streaming_batches"

if os.path.exists(STREAMING_PATH):
    files = glob.glob(os.path.join(STREAMING_PATH, "*.csv"))

    print("\n=== STREAMING BATCH INGESTION ===")

    for file in files:

        if file in processed_files:
            print(f"Skipping already processed: {file}")
            continue

        print(f"\nProcessing: {file}")

        df = pd.read_csv(file)

        # ---- Fix datatypes ----
        df["transaction_id"] = pd.to_numeric(df["transaction_id"], errors="coerce")
        df["customer_id"] = pd.to_numeric(df["customer_id"], errors="coerce")
        df["product_id"] = pd.to_numeric(df["product_id"], errors="coerce")
        df["amount"] = pd.to_numeric(df["amount"], errors="coerce")
        df["transaction_date"] = pd.to_datetime(df["transaction_date"], errors="coerce")

        # ---- Corruption detection ----
        bad = df[
            df["transaction_id"].isna() |
            df["customer_id"].isna() |
            df["product_id"].isna() |
            df["amount"].isna() |
            df["transaction_date"].isna() |
            (df["amount"] <= 0)
        ]

        good = df.drop(bad.index)
        log_metrics(os.path.basename(file), len(df), good, bad)

        if len(bad) > 0:
            error_file = os.path.basename(file).replace(".csv", "_bad.csv")
            bad.to_csv(f"{ERROR_PATH}/{error_file}", index=False)

        df = good

        if len(df) == 0:
            continue

        # ---- Append to bronze ----
        df.to_parquet(
        os.path.join(BASE_PATH, "transactions"),
        engine="pyarrow",
        index=False
    )

        # ---- Mark processed ----
        log_processed(file)

        print(f"Ingested: {file}")

else:
    print("\nNo streaming batches found")


print("\n✅ Ingestion completed with incremental loading!")