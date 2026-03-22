from sqlalchemy import create_engine, text
import pandas as pd

# ---------------- DB CONNECTION ----------------
engine = create_engine(
    "postgresql+psycopg2://admin:password123@localhost:5432/analytics_dw"
)

# ---------------- READ SQL FILE ----------------
with open("warehouse/queries.sql", "r") as f:
    queries = f.read().split(";")   # split multiple queries

# ---------------- EXECUTE QUERIES ----------------
with engine.connect() as conn:
    for q in queries:
        q = q.strip()
        
        if not q:
            continue

        print("\n" + "="*60)
        print("🔹 Running Query:")
        print(q)

        try:
            # Try to fetch result (for SELECT queries)
            df = pd.read_sql(text(q), conn)

            if df.empty:
                print("\n⚠️ No data returned")
            else:
                print("\n📊 OUTPUT:")
                print(df.to_string(index=False))

        except Exception as e:
            # For non-select queries
            conn.execute(text(q))
            print("✅ Query executed (no output)")

print("\n🎉 All queries executed successfully!")