from sqlalchemy import create_engine, text

engine = create_engine(
    "postgresql+psycopg2://admin:password123@localhost:5432/analytics_dw"
)

with open("warehouse/schema.sql", "r") as f:
    schema_sql = f.read()

with engine.begin() as conn:
    conn.execute(text(schema_sql))

print("✅ Schema created successfully")