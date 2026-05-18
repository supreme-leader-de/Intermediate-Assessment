import pandas as pd
import numpy as np
import time
import os
from datetime import datetime, timedelta
import random

# -----------------------------
# CONFIG
# -----------------------------
OUTPUT_PATH = "data/raw/streaming_batches"  # ✅ FIXED
BATCH_SIZE = 500
NUM_BATCHES = 20

os.makedirs(OUTPUT_PATH, exist_ok=True)


# -----------------------------
# GENERATE ONE BATCH
# -----------------------------
def generate_batch(batch_id):
    current_time = datetime.now()
    data = []

    for i in range(BATCH_SIZE):
        transaction_id = batch_id * 100000 + i

        customer_id = random.randint(1, 50000)
        product_id = random.randint(1, 5000)

        # DATA SKEW
        if random.random() < 0.1:
            customer_id = random.choice([100, 200, 300])

        # FRAUD SPIKES
        amount = round(random.uniform(10, 1000), 2)
        if random.random() < 0.02:
            amount = round(random.uniform(5000, 20000), 2)

        # LATE DATA
        if random.random() < 0.1:
            event_time = current_time - timedelta(minutes=random.randint(15, 60))
        else:
            event_time = current_time

        channel = random.choice(["Online", "Store", "App"])

        data.append([
            transaction_id,
            customer_id,
            product_id,
            amount,
            event_time,
            "SUCCESS",
            channel,
            event_time.year,
            event_time.month
        ])

    df = pd.DataFrame(data, columns=[
        "transaction_id",
        "customer_id",
        "product_id",
        "amount",
        "transaction_date",
        "status",
        "channel",
        "year",
        "month"
    ])

    return df


# -----------------------------
# STREAM SIMULATION
# -----------------------------
print("Starting streaming batch generation...\n")

for batch in range(NUM_BATCHES):
    df = generate_batch(batch)

    file_path = f"{OUTPUT_PATH}/batch_{batch}.parquet"
    df.to_parquet(file_path, index=False)

    print(f"Batch {batch} generated")

    time.sleep(5)

print("\nStreaming batch generation completed")