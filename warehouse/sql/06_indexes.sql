CREATE INDEX IF NOT EXISTS idx_fact_customer
ON warehouse.fact_transaction(customer_sk);

CREATE INDEX IF NOT EXISTS idx_fact_product
ON warehouse.fact_transaction(product_sk);

CREATE INDEX IF NOT EXISTS idx_fact_date
ON warehouse.fact_transaction(date_sk);

CREATE INDEX IF NOT EXISTS idx_fact_transaction_id
ON warehouse.fact_transaction(transaction_id);

CREATE INDEX IF NOT EXISTS idx_customer_business_key
ON warehouse.dim_customer(customer_id);

CREATE INDEX IF NOT EXISTS idx_product_business_key
ON warehouse.dim_product(product_id);