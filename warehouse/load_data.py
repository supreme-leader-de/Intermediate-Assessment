import pandas as pd
import os
from sqlalchemy import create_engine, text

# ---------------- DB CONNECTION ----------------
engine = create_engine(
    "postgresql+psycopg2://admin:password123@localhost:5432/analytics_dw"
)

# ---------------- PATH ----------------
BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_PATH = os.path.join(BASE_DIR, "data", "bronze")


# ---------------- READ PARQUET ----------------
def read_parquet_folder(path):
    parquet_files = [
        os.path.join(root, file)
        for root, _, files in os.walk(path)
        for file in files if file.endswith(".parquet")
    ]

    if not parquet_files:
        raise Exception(f"No parquet files found in {path}")

    return pd.concat([pd.read_parquet(f) for f in parquet_files], ignore_index=True)


# ---------------- LOAD CUSTOMERS ----------------
df_customers = read_parquet_folder(os.path.join(DATA_PATH, "customers"))
df_customers["customer_id"] = df_customers["customer_id"].astype(int)

df_customers.to_sql(
    "dim_customers",
    engine,
    if_exists="append",
    index=False
)


# ---------------- LOAD PRODUCTS ----------------
df_products = read_parquet_folder(os.path.join(DATA_PATH, "products"))
df_products["product_id"] = df_products["product_id"].astype(int)

df_products = df_products.drop_duplicates(subset=["product_id"])

existing_products = pd.read_sql("SELECT product_id FROM dim_products", engine)

df_products = df_products[
    ~df_products["product_id"].isin(existing_products["product_id"])
]

if not df_products.empty:
    df_products.to_sql(
        "dim_products",
        engine,
        if_exists="append",
        index=False
    )


# ---------------- LOAD TRANSACTIONS (STAGING) ----------------
df_transactions = read_parquet_folder(os.path.join(DATA_PATH, "transactions"))

df_transactions = df_transactions[
    ["transaction_id", "customer_id", "product_id", "amount", "transaction_date"]
]

df_transactions["transaction_id"] = df_transactions["transaction_id"].astype(int)
df_transactions["customer_id"] = df_transactions["customer_id"].astype(int)
df_transactions["product_id"] = df_transactions["product_id"].astype(int)

df_transactions.to_sql(
    "temp_transactions",
    engine,
    if_exists="replace",
    index=False
)


# ---------------- LOAD FACT TABLE ----------------
with engine.begin() as conn:
    conn.execute(text("""
        INSERT INTO fact_transactions (
            transaction_id,
            customer_sk,
            product_id,
            amount,
            transaction_date
        )
        SELECT
            t.transaction_id,
            c.customer_sk,
            t.product_id,
            t.amount,
            t.transaction_date
        FROM (
            SELECT DISTINCT * FROM temp_transactions
        ) t
        JOIN dim_customers c
            ON t.customer_id = c.customer_id
        WHERE c.is_current = TRUE
        ON CONFLICT (transaction_id) DO NOTHING;
    """))


# ---------------- FINAL CHECK ----------------
with engine.connect() as conn:
    print("dim_customers:", conn.execute(text("SELECT COUNT(*) FROM dim_customers")).fetchone()[0])
    print("dim_products:", conn.execute(text("SELECT COUNT(*) FROM dim_products")).fetchone()[0])
    print("fact_transactions:", conn.execute(text("SELECT COUNT(*) FROM fact_transactions")).fetchone()[0])

print("✅ Pipeline completed")