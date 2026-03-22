-- PRODUCTS
CREATE TABLE IF NOT EXISTS dim_products (
    product_id INT PRIMARY KEY,
    product_name VARCHAR(100),
    category VARCHAR(50),
    price DECIMAL(10,2)
);

-- CUSTOMERS (SCD TYPE 2)
CREATE TABLE IF NOT EXISTS dim_customers (
    customer_sk SERIAL PRIMARY KEY,
    customer_id INT,
    name VARCHAR(100),
    signup_date TIMESTAMP,
    region VARCHAR(50),
    effective_from TIMESTAMP,
    effective_to TIMESTAMP,
    is_current BOOLEAN DEFAULT TRUE
);

-- STAGING TABLE
CREATE TABLE IF NOT EXISTS temp_transactions (
    transaction_id INT,
    customer_id INT,
    product_id INT,
    amount DECIMAL(10,2),
    transaction_date TIMESTAMP
);

-- FACT TABLE
CREATE TABLE IF NOT EXISTS fact_transactions (
    transaction_id INT PRIMARY KEY,
    customer_sk INT REFERENCES dim_customers(customer_sk),
    product_id INT REFERENCES dim_products(product_id),
    amount DECIMAL(10,2),
    transaction_date TIMESTAMP
);