from pathlib import Path
from urllib.parse import urlparse
import subprocess

import pandas as pd
import yaml


PROJECT_ROOT = Path(__file__).resolve().parents[1]
CONFIG_PATH = PROJECT_ROOT / "config" / "pipeline_config.yaml"
SCHEMA_SQL_PATH = PROJECT_ROOT / "warehouse" / "schema.sql"
EXPORT_DIR = PROJECT_ROOT / "warehouse" / "tmp_exports"


def load_config() -> dict:
    with CONFIG_PATH.open("r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def resolve_path(path_str: str) -> Path:
    normalized = path_str.replace("\\", "/")
    if normalized.startswith("project/"):
        normalized = normalized[len("project/") :]
    return PROJECT_ROOT / normalized


def run_cmd(cmd: list[str], input_text: str | None = None) -> str:
    result = subprocess.run(
        cmd,
        input=input_text,
        text=True,
        capture_output=True,
        check=True,
    )
    return result.stdout


def find_postgres_container() -> str:
    out = run_cmd(["docker", "ps", "--format", "{{.Names}}"])
    names = [line.strip() for line in out.splitlines() if line.strip()]
    for name in names:
        if "postgres" in name:
            return name
    raise RuntimeError("No running postgres container found.")


def get_db_info(config: dict) -> tuple[str, str, str]:
    db_cfg = config["warehouse"]["connection"]
    jdbc_url = db_cfg["url"]
    parsed = urlparse(jdbc_url.replace("jdbc:", "", 1))
    db_name = parsed.path.lstrip("/")
    user = db_cfg["user"]
    password = db_cfg["password"]
    return db_name, user, password


def load_source_data(config: dict) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    silver_root = resolve_path(config["paths"]["silver"])
    bronze_root = resolve_path(config["paths"]["bronze"])

    customers = pd.read_parquet(silver_root / "customers" / "customers.parquet")
    transactions = pd.read_parquet(silver_root / "transactions" / "transactions.parquet")
    products = pd.read_parquet(bronze_root / "products")
    return customers, products, transactions


def build_dimension_and_fact_tables(
    customers: pd.DataFrame,
    products: pd.DataFrame,
    transactions: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    dim_customer = customers[
        [
            "customer_id",
            "name",
            "region",
            "effective_from",
            "effective_to",
            "is_current",
        ]
    ].copy()

    dim_customer["effective_from"] = pd.to_datetime(
        dim_customer["effective_from"], errors="coerce"
    ).dt.date
    dim_customer["effective_to"] = pd.to_datetime(
        dim_customer["effective_to"], errors="coerce"
    ).dt.date
    dim_customer["is_current"] = dim_customer["is_current"].astype(bool)

    dim_product = products[["product_id", "product_name", "category"]].copy()
    dim_product = dim_product.drop_duplicates(subset=["product_id"])

    fact = transactions[
        [
            "transaction_id",
            "customer_id",
            "product_id",
            "amount",
            "transaction_date",
            "status",
            "channel",
        ]
    ].copy()

    fact = fact.drop_duplicates(subset=["transaction_id"])
    fact["transaction_date"] = pd.to_datetime(
        fact["transaction_date"], errors="coerce"
    ).dt.date
    fact["avg_amount"] = fact.groupby("customer_id")["amount"].transform("mean")
    fact["is_fraud"] = fact["amount"] > 5000
    return dim_customer, dim_product, fact


def export_csvs(dim_customer: pd.DataFrame, dim_product: pd.DataFrame, fact: pd.DataFrame) -> tuple[Path, Path, Path]:
    EXPORT_DIR.mkdir(parents=True, exist_ok=True)
    dim_customer_csv = EXPORT_DIR / "dim_customer.csv"
    dim_product_csv = EXPORT_DIR / "dim_product.csv"
    fact_csv = EXPORT_DIR / "fact_transactions.csv"

    dim_customer.to_csv(dim_customer_csv, index=False)
    dim_product.to_csv(dim_product_csv, index=False)
    fact.to_csv(fact_csv, index=False)
    return dim_customer_csv, dim_product_csv, fact_csv


def apply_schema(container: str, db_name: str, user: str) -> None:
    sql = SCHEMA_SQL_PATH.read_text(encoding="utf-8")
    run_cmd(["docker", "exec", "-i", container, "psql", "-U", user, "-d", db_name], input_text=sql)


def copy_to_container(container: str, local_path: Path, container_path: str) -> None:
    run_cmd(["docker", "cp", str(local_path), f"{container}:{container_path}"])


def copy_table(container: str, db_name: str, user: str, table: str, columns: str, csv_path: str) -> None:
    copy_sql = f"\\copy {table}({columns}) FROM '{csv_path}' WITH (FORMAT csv, HEADER true)"
    run_cmd(["docker", "exec", container, "psql", "-U", user, "-d", db_name, "-c", copy_sql])


def run_analytical_queries(container: str, db_name: str, user: str) -> None:
    queries = {
        "Monthly Revenue": """
            SELECT
                DATE_TRUNC('month', transaction_date)::date AS month,
                ROUND(SUM(amount)::numeric, 2) AS monthly_revenue,
                COUNT(*) AS transaction_count
            FROM fact_transactions
            GROUP BY 1
            ORDER BY 1;
        """,
        "Top Products": """
            SELECT
                p.product_id,
                p.product_name,
                p.category,
                ROUND(SUM(f.amount)::numeric, 2) AS total_revenue,
                COUNT(*) AS transaction_count
            FROM fact_transactions f
            JOIN dim_product p ON p.product_id = f.product_id
            GROUP BY 1,2,3
            ORDER BY total_revenue DESC
            LIMIT 10;
        """,
        "Regional Performance": """
            SELECT
                c.region,
                ROUND(SUM(f.amount)::numeric, 2) AS total_revenue,
                COUNT(DISTINCT f.customer_id) AS unique_customers,
                COUNT(*) AS transaction_count
            FROM fact_transactions f
            JOIN dim_customer c
              ON c.customer_id = f.customer_id
             AND c.is_current = TRUE
            GROUP BY 1
            ORDER BY total_revenue DESC;
        """,
        "Customer Retention": """
            WITH monthly_activity AS (
                SELECT
                    customer_id,
                    DATE_TRUNC('month', transaction_date)::date AS month
                FROM fact_transactions
                GROUP BY 1,2
            ),
            lagged AS (
                SELECT
                    customer_id,
                    month,
                    LAG(month) OVER (PARTITION BY customer_id ORDER BY month) AS prev_month
                FROM monthly_activity
            )
            SELECT
                month,
                COUNT(*) AS active_customers,
                COUNT(*) FILTER (
                    WHERE prev_month = (month - INTERVAL '1 month')::date
                ) AS retained_customers,
                ROUND(
                    100.0 * COUNT(*) FILTER (
                        WHERE prev_month = (month - INTERVAL '1 month')::date
                    ) / NULLIF(COUNT(*), 0),
                    2
                ) AS retention_rate_pct
            FROM lagged
            GROUP BY month
            ORDER BY month;
        """,
    }

    for name, sql in queries.items():
        print(f"\n===== {name} =====")
        out = run_cmd(
            [
                "docker",
                "exec",
                container,
                "psql",
                "-U",
                user,
                "-d",
                db_name,
                "-P",
                "pager=off",
                "-c",
                sql,
            ]
        )
        print(out)


def run_warehouse_pipeline() -> None:
    config = load_config()
    db_name, user, _password = get_db_info(config)
    container = find_postgres_container()

    customers, products, transactions = load_source_data(config)
    dim_customer, dim_product, fact = build_dimension_and_fact_tables(
        customers=customers,
        products=products,
        transactions=transactions,
    )

    dim_customer_csv, dim_product_csv, fact_csv = export_csvs(
        dim_customer=dim_customer,
        dim_product=dim_product,
        fact=fact,
    )

    apply_schema(container=container, db_name=db_name, user=user)

    copy_to_container(container, dim_customer_csv, "/tmp/dim_customer.csv")
    copy_to_container(container, dim_product_csv, "/tmp/dim_product.csv")
    copy_to_container(container, fact_csv, "/tmp/fact_transactions.csv")

    copy_table(
        container=container,
        db_name=db_name,
        user=user,
        table="dim_customer",
        columns="customer_id,name,region,effective_from,effective_to,is_current",
        csv_path="/tmp/dim_customer.csv",
    )
    copy_table(
        container=container,
        db_name=db_name,
        user=user,
        table="dim_product",
        columns="product_id,product_name,category",
        csv_path="/tmp/dim_product.csv",
    )
    copy_table(
        container=container,
        db_name=db_name,
        user=user,
        table="fact_transactions",
        columns="transaction_id,customer_id,product_id,amount,transaction_date,status,channel,avg_amount,is_fraud",
        csv_path="/tmp/fact_transactions.csv",
    )

    run_analytical_queries(container=container, db_name=db_name, user=user)
    print("Warehouse load and analytics complete.")


if __name__ == "__main__":
    run_warehouse_pipeline()
