CREATE SCHEMA IF NOT EXISTS staging;

DROP TABLE IF EXISTS staging.transactions;

CREATE TABLE staging.transactions
(
    product_id BIGINT,
    customer_id BIGINT,
    transaction_id VARCHAR(100),

    amount NUMERIC(14,2),
    transaction_date TIMESTAMP,

    status VARCHAR(50),
    channel VARCHAR(50),
    region VARCHAR(100),

    product_name VARCHAR(255),
    category VARCHAR(100),
    price NUMERIC(14,2),

    year INTEGER,
    month INTEGER,

    ingested_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);