import pandas as pd
import random
from datetime import datetime, timedelta
import os

N = 50000
regions = ["North","South","East","West","Central"]

data = []
start = datetime(2024,1,1)

for i in range(1, N+1):
    signup = start + timedelta(days=random.randint(0, 700))
    data.append([
        i,
        f"Customer{i}",
        random.choice(regions),
        signup.strftime("%Y-%m-%d"),
        True,
        signup.strftime("%Y-%m-%d"),
        None
    ])

df = pd.DataFrame(data, columns=[
    "customer_id","name","region",
    "signup_date","is_current",
    "effective_from","effective_to"
])

# Add SCD Type 2 changes (10% customers move region)
updates = df.sample(int(N*0.1)).copy()

scd_records = []
for _, row in updates.iterrows():
    change_date = datetime(2026,1,1)
    
    # Old record (expired)
    old_row = row.copy()
    old_row["is_current"] = False
    old_row["effective_to"] = change_date.strftime("%Y-%m-%d")
    scd_records.append(old_row.tolist())
    
    # New record (current)
    new_row = [
        row["customer_id"],
        row["name"],
        random.choice(regions),
        row["signup_date"],
        True,
        change_date.strftime("%Y-%m-%d"),
        None
    ]
    scd_records.append(new_row)

df = pd.concat([df, pd.DataFrame(scd_records, columns=df.columns)], ignore_index=True)

# Ensure directory exists
os.makedirs("../data/raw", exist_ok=True)

df.to_csv("../data/raw/customers.csv", index=False)
print("Generated 50K customers + SCD records.")