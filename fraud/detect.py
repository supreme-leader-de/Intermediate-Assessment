from pathlib import Path

import pandas as pd
import yaml

CONFIG_PATH = Path(__file__).resolve().parents[1] / "config" / "pipeline_config.yaml"


def load_config():
    with open(CONFIG_PATH, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


def run_fraud_detection():
    log_path = Path("fraud_detect.log")
    log_path.write_text("[fraud] start\n", encoding="utf-8")
    config = load_config()
    
    # Convert config paths to absolute paths relative to project dir
    project_dir = Path.cwd()
    silver_dir = project_dir / config["paths"]["silver"].replace("project/", "").replace("project\\", "")
    fraud_dir = project_dir / config["paths"]["fraud"].replace("project/", "").replace("project\\", "")
    
    fraud_dir.mkdir(parents=True, exist_ok=True)
    with log_path.open("a", encoding="utf-8") as log:
        log.write(f"silver={silver_dir} fraud={fraud_dir}\n")

    parquet_path = silver_dir / "transactions" / "transactions.parquet"
    if not parquet_path.exists():
        raise FileNotFoundError(f"Silver transactions not found at {parquet_path}")

    # read parquet using pandas/pyarrow to avoid Spark Windows native IO issues
    df = pd.read_parquet(parquet_path)
    df["transaction_date"] = pd.to_datetime(df["transaction_date"]).dt.date

    high_value = df[df["amount"] > 5000]
    freq = (
        df.groupby(["customer_id", "transaction_date"], as_index=False)
        .agg(daily_txn_count=("transaction_id", "count"), daily_amount=("amount", "sum"))
    )

    mean_amt = float(freq["daily_amount"].mean()) if not freq.empty else 0.0
    std_amount = float(freq["daily_amount"].std(ddof=0)) if not freq.empty else 0.0
    threshold = mean_amt + 3 * std_amount if std_amount > 0 else mean_amt * 2 + 1000
    spikes = freq[freq["daily_amount"] > threshold]

    spikes = spikes.assign(transaction_id=None, amount=spikes["daily_amount"])
    spikes = spikes[["customer_id", "transaction_id", "amount", "transaction_date"]]

    flagged_customers = pd.concat(
        [
            high_value[["customer_id", "transaction_id", "amount", "transaction_date"]],
            spikes,
        ],
        ignore_index=True,
    )
    flagged_customers["flagged_at"] = pd.Timestamp.now()
    flagged_customers["reason"] = flagged_customers["amount"].apply(
        lambda x: "high_value" if x > 5000 else "daily_spike"
    )
    flagged_customers["is_fraud"] = 1

    output_path = fraud_dir / "flagged_transactions"
    output_path.mkdir(parents=True, exist_ok=True)
    flagged_customers.to_parquet(output_path / "part-0.parquet", index=False)

    with log_path.open("a", encoding="utf-8") as log:
        log.write("[fraud] detection finished\n")
    print("[fraud] detection finished")


if __name__ == "__main__":
    run_fraud_detection()
