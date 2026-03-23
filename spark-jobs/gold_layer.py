import pandas as pd
from pathlib import Path

BASE = Path.cwd()
SILVER = BASE / "data" / "silver"
GOLD = BASE / "data" / "gold"
GOLD.mkdir(parents=True, exist_ok=True)

s_customers = SILVER / "customers" / "customers.parquet"
s_logs = SILVER / "logs" / "logs.parquet"
s_transactions = SILVER / "transactions" / "transactions.parquet"

if not s_customers.exists() or not s_logs.exists() or not s_transactions.exists():
    raise FileNotFoundError("One or more silver parquet files are missing. Run silver transform first.")

cust = pd.read_parquet(s_customers)
logs = pd.read_parquet(s_logs)
tx = pd.read_parquet(s_transactions)

# Customer gold metrics
cust["is_current"] = cust["is_current"].astype(bool)
if "customer_age_days" not in cust.columns:
    if "signup_date" in cust.columns:
        cust["signup_date"] = pd.to_datetime(cust["signup_date"], errors="coerce")
        cust["customer_age_days"] = (pd.Timestamp.today() - cust["signup_date"]).dt.days
    else:
        cust["customer_age_days"] = None

cm = cust.groupby("region").agg(
    total_customers=("customer_id", "nunique"),
    current_customers=("is_current", "sum"),
    avg_age_days=("customer_age_days", "mean"),
).reset_index()
cm["snapshot_date"] = pd.Timestamp("today").normalize()

# Service gold metrics
logs["status_category"] = logs["status_code"].apply(lambda s: "SUCCESS" if s < 400 else "CLIENT_ERROR" if s < 500 else "SERVER_ERROR")
sm = logs.groupby("service").agg(
    total_requests=("status_code", "count"),
    error_requests=("is_error", "sum"),
    avg_response_ms=("response_time_ms", "mean"),
)
sm["error_rate_pct"] = sm["error_requests"] * 100.0 / sm["total_requests"]
sm = sm.reset_index()
sm["snapshot_date"] = pd.Timestamp("today").normalize()

# Transaction gold metrics
if "transaction_date" in tx.columns:
    tx["transaction_date"] = pd.to_datetime(tx["transaction_date"], errors="coerce")
    tx["year_month"] = tx["transaction_date"].dt.to_period("M").astype(str)
else:
    tx["year_month"] = "unknown"

monthly = tx.groupby("year_month").agg(
    monthly_revenue=("amount", "sum"),
    transaction_count=("transaction_id", "nunique"),
).reset_index()

# Top products
prod = tx.groupby("product_id").agg(
    total_sales=("amount", "sum"),
    unique_customers=("customer_id", "nunique"),
).reset_index().sort_values("total_sales", ascending=False).head(20)

# Save gold
GOLD.mkdir(parents=True, exist_ok=True)
cm.to_parquet(GOLD / "customer_metrics.parquet", index=False)
sm.to_parquet(GOLD / "service_metrics.parquet", index=False)
monthly.to_parquet(GOLD / "monthly_revenue.parquet", index=False)
prod.to_parquet(GOLD / "top_products.parquet", index=False)

print("Gold layer files written:")
print((GOLD / "customer_metrics.parquet").resolve())
print((GOLD / "service_metrics.parquet").resolve())
print((GOLD / "monthly_revenue.parquet").resolve())
print((GOLD / "top_products.parquet").resolve())
